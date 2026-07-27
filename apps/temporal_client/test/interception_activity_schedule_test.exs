defmodule Temporal.Client.InterceptionActivityScheduleTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.{Activity, ActivityHandle, Connection, Schedule}

  defmodule StageInterceptor do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: :all

    @impl true
    def intercept(operation, input, next, owner) do
      send(owner, {:stage, operation, input})
      next.(input)
    end
  end

  defmodule Terminal do
    @moduledoc false
    @behaviour Temporal.Common.Interceptor

    @impl true
    def operations, do: [:client_rpc]

    @impl true
    def intercept(:client_rpc, input, _next, owner) do
      send(owner, {:rpc, input.rpc, input.request})

      case input.rpc do
        :poll_activity_execution ->
          {:ok, %{outcome: %{value: {:result, Connection.encode(input.connection, [:done])}}}}

        _other ->
          {:ok, %{run_id: "run-1", conflict_token: <<>>}}
      end
    end
  end

  defp connection do
    %Connection{
      channel: nil,
      target: "localhost:7233",
      namespace: "ns",
      identity: "client",
      interceptors: [{StageInterceptor, self()}, {Terminal, self()}]
    }
  end

  describe "Schedule" do
    test "create routes through :create_schedule before the spec is converted" do
      client = Schedule.new(connection())

      spec = [
        spec: [intervals: [{24, :hour}]],
        action: [workflow: "Report", args: [:daily], task_queue: "tq"]
      ]

      assert {:ok, handle} = Schedule.create(client, "nightly", spec)
      assert handle.schedule_id == "nightly"

      assert_received {:stage, :create_schedule, input}
      assert input.schedule_id == "nightly"
      assert input.schedule == spec
    end

    test "an interceptor can rewrite the schedule id it is given" do
      defmodule ScheduleRewriter do
        @moduledoc false
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:create_schedule]

        @impl true
        def intercept(:create_schedule, input, next, _config),
          do: next.(%{input | schedule_id: "prefixed-" <> input.schedule_id})
      end

      connection = %{
        connection()
        | interceptors: [{ScheduleRewriter, nil}, {StageInterceptor, self()}, {Terminal, self()}]
      }

      assert {:ok, handle} =
               Schedule.create(Schedule.new(connection), "nightly",
                 spec: [intervals: [{24, :hour}]],
                 action: [workflow: "Report", task_queue: "tq"]
               )

      assert_received {:rpc, :create_schedule, request}
      assert request.schedule_id == "prefixed-nightly"
      assert handle.schedule_id == "prefixed-nightly"
    end
  end

  describe "Activity client" do
    test "start routes through :start_activity with the resolved Activity type" do
      client = Activity.new(connection())

      assert {:ok, %ActivityHandle{}} =
               Activity.start(client, "Charge", [1, 2], id: "act-1", task_queue: "tq")

      assert_received {:stage, :start_activity, input}
      assert input.activity_type == "Charge"
      assert input.args == [1, 2]
      assert Keyword.get(input.options, :id) == "act-1"
    end

    test "a rewritten activity type reaches the request" do
      defmodule TypeRewriter do
        @moduledoc false
        @behaviour Temporal.Common.Interceptor

        @impl true
        def operations, do: [:start_activity]

        @impl true
        def intercept(:start_activity, input, next, _config),
          do: next.(%{input | activity_type: "Rewritten"})
      end

      connection = %{
        connection()
        | interceptors: [{TypeRewriter, nil}, {Terminal, self()}]
      }

      Activity.start(Activity.new(connection), "Charge", [], id: "act-1", task_queue: "tq")

      assert_received {:rpc, :start_activity_execution, request}
      assert request.activity_type.name == "Rewritten"
    end

    test "list and count route through their stages" do
      client = Activity.new(connection())

      Activity.list(client, "ActivityType = 'Charge'")
      assert_received {:stage, :list_activities, %{query: "ActivityType = 'Charge'"}}

      Activity.count(client, "ActivityType = 'Charge'")
      assert_received {:stage, :count_activities, %{query: "ActivityType = 'Charge'"}}
    end
  end

  describe "ActivityHandle" do
    setup do
      {:ok, handle: ActivityHandle.new(connection(), "act-1", "run-1")}
    end

    test "result routes through :activity_result", %{handle: handle} do
      assert {:ok, :done} = ActivityHandle.result(handle)

      assert_received {:stage, :activity_result, input}
      assert input.activity_id == "act-1"
      assert input.run_id == "run-1"
    end

    test "describe routes through :describe_activity", %{handle: handle} do
      ActivityHandle.describe(handle)

      assert_received {:stage, :describe_activity, %{activity_id: "act-1", run_id: "run-1"}}
    end

    test "cancel and terminate carry the reason", %{handle: handle} do
      ActivityHandle.cancel(handle, "no longer needed")
      assert_received {:stage, :cancel_activity, %{reason: "no longer needed"}}

      ActivityHandle.terminate(handle, "stuck")
      assert_received {:stage, :terminate_activity, %{reason: "stuck"}}
    end

    test "a nil run id reaches the stage as an empty string, matching the wire" do
      handle = ActivityHandle.new(connection(), "act-1")

      ActivityHandle.describe(handle)

      assert_received {:stage, :describe_activity, %{run_id: ""}}
    end
  end

  test "an interceptor declaring only :client_rpc never sees the new stages" do
    defmodule LegacyInterceptor do
      @moduledoc false
      @behaviour Temporal.Common.Interceptor

      @impl true
      def intercept(operation, input, next, owner) do
        send(owner, {:legacy, operation})
        next.(input)
      end
    end

    connection = %{
      connection()
      | interceptors: [{LegacyInterceptor, self()}, {Terminal, self()}]
    }

    Activity.start(Activity.new(connection), "Charge", [], id: "act-1", task_queue: "tq")

    assert_received {:legacy, :client_rpc}
    refute_received {:legacy, :start_activity}
  end
end
