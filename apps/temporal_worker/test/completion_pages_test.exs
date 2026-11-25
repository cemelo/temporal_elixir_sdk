defmodule Temporal.Worker.CompletionPagesTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Command.V1, as: Command
  alias Temporal.Api.Common.V1.{Payload, Payloads}
  alias Temporal.Api.Workflowservice.V1.RespondWorkflowTaskCompletedRequest, as: Request
  alias Temporal.Client.Connection
  alias Temporal.Failure.ApplicationError
  alias Temporal.Worker.{CompletionPages, NamespaceInfo}

  defp command(size, id) do
    %Command.Command{
      command_type: :COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
      attributes:
        {:schedule_activity_task_command_attributes,
         %Command.ScheduleActivityTaskCommandAttributes{
           activity_id: id,
           input: %Payloads{payloads: [%Payload{data: :binary.copy("x", size)}]}
         }}
    }
  end

  defp request(commands) do
    %Request{
      task_token: "token",
      identity: "worker",
      namespace: "default",
      resource_id: "workflow:wf-1",
      commands: commands,
      messages: [%Temporal.Api.Protocol.V1.Message{id: "m-1"}],
      worker_instance_key: "worker-1"
    }
  end

  defp ids(commands) do
    Enum.map(commands, fn %{attributes: {_tag, %{activity_id: id}}} -> id end)
  end

  @paginating %NamespaceInfo{capabilities: %{workflow_task_completion_pagination: true}}

  describe "paginate/2" do
    test "a completion that fits is sent whole" do
      request = request([command(100, "a")])
      assert CompletionPages.paginate(request, 10_000) == {:single, request}
    end

    test "commands are distributed in order, and everything else rides on the final page" do
      commands = for index <- 1..7, do: command(400, "a-#{index}")

      assert {:paginated, pages, final} = CompletionPages.paginate(request(commands), 1_000)

      assert length(pages) > 1
      assert Enum.map(pages, & &1.page_number) == Enum.to_list(0..(length(pages) - 1))
      assert Enum.all?(pages, & &1.intermediate_page)
      assert Enum.flat_map(pages, &ids(&1.commands)) == ids(commands)

      for page <- pages do
        assert page.task_token == "token"
        assert page.identity == "worker"
        assert page.namespace == "default"
        assert page.resource_id == "workflow:wf-1"
        assert page.messages == []
        assert page.worker_instance_key == ""
        assert byte_size(Request.encode(page)) <= 1_000 + 200
      end

      assert final.commands == []
      refute final.intermediate_page
      assert final.page_number == length(pages)
      assert [%{id: "m-1"}] = final.messages
      assert final.worker_instance_key == "worker-1"
    end

    test "a completion that cannot be split is sent whole for the server to judge" do
      no_commands = %{
        request([])
        | query_results: %{
            "q" => %Temporal.Api.Query.V1.WorkflowQueryResult{
              error_message: String.duplicate("e", 5_000)
            }
          }
      }

      assert {:single, ^no_commands} = CompletionPages.paginate(no_commands, 1_000)

      one_huge = request([command(100, "small"), command(5_000, "huge")])
      assert {:single, ^one_huge} = CompletionPages.paginate(one_huge, 1_000)
    end
  end

  describe "check_size/2" do
    test "only applies where pagination is on and a limit is advertised" do
      commands = [command(2_000, "a"), command(2_000, "b")]

      assert CompletionPages.check_size(commands, nil) == :ok

      assert CompletionPages.check_size(commands, %NamespaceInfo{completion_size_limit: 100}) ==
               :ok

      assert CompletionPages.check_size(commands, @paginating) == :ok

      assert CompletionPages.check_size(commands, %{@paginating | completion_size_limit: 100_000}) ==
               :ok

      assert {:error, %ApplicationError{type: "RequestTooLarge", non_retryable: true} = error} =
               CompletionPages.check_size(commands, %{@paginating | completion_size_limit: 1_000})

      assert error.message == "Workflow task completion exceeds the namespace size limit"
      assert CompletionPages.request_too_large?(error)
    end
  end

  describe "respond/3" do
    defmodule Server do
      @moduledoc false
      def intercept(:client_rpc, input, _next, {owner, agent}) do
        send(owner, {:page, input.request})
        Agent.get_and_update(agent, fn state -> state.(input.request, state) end)
      end
    end

    defp always_ok, do: fn _request, state -> {{:ok, %{}}, state} end

    defp connection(reply) do
      {:ok, agent} = Agent.start_link(fn -> reply end)

      %Connection{
        channel: nil,
        target: "test",
        namespace: "default",
        identity: "worker",
        interceptors: [{Server, {self(), agent}}]
      }
    end

    defp options(info, extra \\ []) do
      [
        namespace_info: info,
        max_completion_page_bytes: 1_000,
        completion_page_resend_backoff_ms: [1, 1],
        task_response_retry: [max_attempts: 1]
      ] ++ extra
    end

    defp received do
      receive do
        {:page, request} -> [request | received()]
      after
        0 -> []
      end
    end

    test "sends every intermediate page before the final one" do
      commands = for index <- 1..6, do: command(400, "a-#{index}")

      assert {:ok, _} =
               CompletionPages.respond(
                 connection(always_ok()),
                 request(commands),
                 options(@paginating)
               )

      pages = received()
      {intermediate, [final]} = Enum.split(pages, -1)

      assert Enum.all?(intermediate, & &1.intermediate_page)
      refute final.intermediate_page
      assert final.page_number == length(intermediate)

      assert intermediate |> Enum.sort_by(& &1.page_number) |> Enum.flat_map(&ids(&1.commands)) ==
               ids(commands)
    end

    test "a Namespace without the capability gets the completion whole" do
      commands = for index <- 1..6, do: command(400, "a-#{index}")
      whole = request(commands)

      assert {:ok, _} =
               CompletionPages.respond(connection(always_ok()), whole, options(%NamespaceInfo{}))

      assert received() == [whole]
    end

    test "lost buffered pages are resent from the first page" do
      lost =
        {:error,
         %GRPC.RPCError{
           status: 9,
           message: "buffer lost",
           details: [%Temporal.Api.Errordetails.V1.WorkflowTaskCompletionBufferLostFailure{}]
         }}

      # The first final page reports the loss; everything after succeeds.
      reply = fn request, state ->
        if request.intermediate_page do
          {{:ok, %{}}, state}
        else
          {lost, fn _request, next -> {{:ok, %{}}, next} end}
        end
      end

      commands = for index <- 1..4, do: command(400, "a-#{index}")

      assert {:ok, _} =
               CompletionPages.respond(connection(reply), request(commands), options(@paginating))

      finals = Enum.reject(received(), & &1.intermediate_page)
      assert length(finals) == 2
    end

    test "any other failure is returned without resending" do
      reply = fn request, state ->
        if request.intermediate_page,
          do: {{:ok, %{}}, state},
          else: {{:error, %GRPC.RPCError{status: 3, message: "invalid"}}, state}
      end

      commands = for index <- 1..4, do: command(400, "a-#{index}")

      assert {:error, %GRPC.RPCError{status: 3}} =
               CompletionPages.respond(connection(reply), request(commands), options(@paginating))

      assert received() |> Enum.reject(& &1.intermediate_page) |> length() == 1
    end

    test "buffer loss is recognised whether the detail arrives decoded or as an Any" do
      any = %Google.Protobuf.Any{
        type_url:
          "type.googleapis.com/temporal.api.errordetails.v1.WorkflowTaskCompletionBufferLostFailure"
      }

      assert CompletionPages.buffer_lost?(%GRPC.RPCError{status: 9, details: [any]})
      refute CompletionPages.buffer_lost?(%GRPC.RPCError{status: 9, details: nil})
      refute CompletionPages.buffer_lost?(:timeout)
    end
  end
end
