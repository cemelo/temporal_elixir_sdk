defmodule Temporal.Worker.PayloadGuardTest do
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias Temporal.Api.Command.V1, as: Command
  alias Temporal.Api.Common.V1.{ActivityType, Header, Memo, Payload, Payloads, SearchAttributes}
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Connection
  alias Temporal.Common.ExternalStorage
  alias Temporal.Common.ExternalStorage.Driver.Memory
  alias Temporal.Failure.ApplicationError
  alias Temporal.Worker.{NamespaceInfo, PayloadGuard}
  alias Temporal.Worker.Executor.Activity, as: ActivityExecutor

  defp payload(size),
    do: %Payload{metadata: %{"encoding" => "binary/plain"}, data: :binary.copy("x", size)}

  defp schedule(input_size) do
    %Command.Command{
      command_type: :COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
      attributes:
        {:schedule_activity_task_command_attributes,
         %Command.ScheduleActivityTaskCommandAttributes{
           activity_id: "a-1",
           input: %Payloads{payloads: [payload(input_size)]}
         }}
    }
  end

  defp limits(blob, memo \\ nil),
    do: [namespace_info: %NamespaceInfo{blob_size_limit: blob, memo_size_limit: memo}]

  describe "check_limits/2" do
    test "passes when nothing is over, when limits are unknown, and when enforcement is off" do
      message = %{commands: [schedule(2_000)]}

      assert PayloadGuard.check_limits(message, limits(10_000)) == :ok
      assert PayloadGuard.check_limits(message, namespace_info: nil) == :ok
      assert PayloadGuard.check_limits(message, id: "no-such-worker") == :ok

      assert PayloadGuard.check_limits(
               message,
               limits(100) ++ [disable_payload_error_limit: true]
             ) == :ok
    end

    test "names an oversized payloads field with the upstream error text and type" do
      assert {:error, %ApplicationError{} = error} =
               PayloadGuard.check_limits(%{commands: [schedule(2_000)]}, limits(1_000))

      assert error.type == "PayloadsTooLarge"
      assert error.non_retryable == false
      assert error.message =~ "[TMPRL1103] Attempted to upload payloads with size that exceeded"
      assert PayloadGuard.too_large?(error)
      refute PayloadGuard.too_large?(%ApplicationError{type: "Other"})
    end

    test "the limit applies to a field's serialized size, not to the sum across fields" do
      message = %{commands: [schedule(600), schedule(600)]}

      assert PayloadGuard.check_limits(message, limits(1_000)) == :ok
    end

    test "a memo is held to the memo limit" do
      memo = %Memo{fields: %{"k" => payload(500)}}

      assert {:error, %ApplicationError{message: message}} =
               PayloadGuard.check_limits(%{memo: memo}, limits(10_000, 100))

      assert message =~ "upload memo"
      assert PayloadGuard.check_limits(%{memo: memo}, limits(10_000)) == :ok
    end

    test "headers and search attributes are not checked" do
      message = %{
        header: %Header{fields: %{"h" => payload(5_000)}},
        search: %SearchAttributes{indexed_fields: %{"s" => payload(5_000)}}
      }

      assert PayloadGuard.check_limits(message, limits(100)) == :ok
    end

    test "warns about a field over the warning size even with no limit known" do
      log =
        capture_log(fn ->
          assert PayloadGuard.check_limits(%{commands: [schedule(600_000)]}, namespace_info: nil) ==
                   :ok
        end)

      assert log =~ "exceeded the warning limit"
    end
  end

  describe "externalize/3" do
    test "stores large payloads in one pass and leaves the rest of the message alone" do
      table = :"payload_guard_#{System.unique_integer([:positive])}"

      connection = %{
        external_storage:
          ExternalStorage.new(drivers: [{Memory, table: table}], payload_size_threshold: 1_000)
      }

      message = %{commands: [schedule(100), schedule(5_000)]}
      stored = PayloadGuard.externalize(message, connection, %{kind: :workflow, namespace: "ns"})

      [%{attributes: {_tag, small}}, %{attributes: {_other, large}}] = stored.commands
      refute ExternalStorage.reference?(hd(small.input.payloads))
      assert ExternalStorage.reference?(hd(large.input.payloads))
      assert large.activity_id == "a-1"
      assert Memory.count(table: table) == 1

      # A stored payload no longer counts against the limit.
      assert PayloadGuard.check_limits(stored, limits(1_000)) == :ok
    end

    test "a connection without storage returns the message untouched" do
      message = %{commands: [schedule(5_000)]}
      assert PayloadGuard.externalize(message, %{external_storage: nil}, %{}) == message
    end
  end

  describe "the Activity executor" do
    defmodule Big do
      use Temporal.Activity, name: "payload-guard-big"

      @impl true
      def execute([size]), do: :crypto.strong_rand_bytes(size)
    end

    defmodule Recorder do
      @moduledoc false
      def intercept(:client_rpc, input, _next, owner) do
        send(owner, {:rpc, input.rpc, input.request})
        {:ok, %{}}
      end
    end

    defp run(size, extra) do
      connection = %Connection{
        channel: nil,
        target: "test",
        namespace: "default",
        identity: "worker",
        data_converter: Temporal.Common.DataConverter.Default,
        interceptors: [{Recorder, self()}]
      }

      task = %WS.PollActivityTaskQueueResponse{
        task_token: "token",
        activity_id: "activity-1",
        activity_type: %ActivityType{name: "payload-guard-big"},
        input: Connection.encode(connection, [size]),
        attempt: 1
      }

      ActivityExecutor.execute(
        task,
        [
          connection: connection,
          task_queue: "queue",
          activities: %{"payload-guard-big" => Big}
        ] ++ extra
      )
    end

    test "a result over the Namespace limit fails the task retryably, naming the cause" do
      run(4_096, limits(1_000))

      assert_receive {:rpc, :respond_activity_task_failed, request}
      assert request.cause == :ACTIVITY_TASK_FAILED_CAUSE_PAYLOADS_TOO_LARGE
      assert request.failure.message =~ "[TMPRL1103]"

      assert {:application_failure_info, %{type: "PayloadsTooLarge", non_retryable: false}} =
               request.failure.failure_info

      refute_received {:rpc, :respond_activity_task_completed, _request}
    end

    test "a result within the limit completes" do
      run(100, limits(1_000))

      assert_receive {:rpc, :respond_activity_task_completed, _request}
    end
  end
end
