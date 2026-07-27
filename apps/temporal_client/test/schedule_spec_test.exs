defmodule Temporal.Client.ScheduleSpecTest do
  @moduledoc "Idiomatic Schedule conversion, update callbacks, and pagination."

  use ExUnit.Case, async: true

  alias Temporal.Api.Schedule.V1
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, Schedule, ScheduleHandle}
  alias Temporal.Client.Schedule.Spec

  defmodule ReportWorkflow do
    def __temporal_workflow_type__, do: "report-workflow"
  end

  defmodule Responder do
    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request})
      responder.(input)
    end

    def operations, do: [:client_rpc]
  end

  defp connection(responder) do
    %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client-id",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{Responder, {self(), responder}}]
    }
  end

  describe "conversion" do
    test "builds a Schedule from keyword options" do
      connection = connection(fn _ -> {:ok, %WS.CreateScheduleResponse{}} end)

      schedule =
        Spec.to_proto(
          [
            spec: [
              intervals: [{24, :hour}, [every: {1, :hour}, offset: {15, :minute}]],
              cron_strings: ["0 12 * * *"],
              timezone: "Europe/Lisbon",
              jitter: {30, :second},
              start_time: ~U[2026-01-01 00:00:00Z]
            ],
            action: [
              workflow: ReportWorkflow,
              id: "report-1",
              args: [:daily],
              task_queue: "reports",
              run_timeout: {5, :minute}
            ],
            policies: [overlap_policy: :SCHEDULE_OVERLAP_POLICY_SKIP, pause_on_failure: true],
            state: [note: "created by test", paused: true, remaining_actions: 3]
          ],
          connection
        )

      assert [%V1.IntervalSpec{interval: day}, %V1.IntervalSpec{interval: hour, phase: phase}] =
               schedule.spec.interval

      assert day.seconds == 86_400
      assert hour.seconds == 3_600
      assert phase.seconds == 900
      assert schedule.spec.cron_string == ["0 12 * * *"]
      assert schedule.spec.timezone_name == "Europe/Lisbon"
      assert schedule.spec.jitter.seconds == 30
      assert schedule.spec.start_time.seconds == DateTime.to_unix(~U[2026-01-01 00:00:00Z])

      assert {:start_workflow, info} = schedule.action.action
      assert info.workflow_id == "report-1"
      assert info.workflow_type.name == "report-workflow"
      assert info.task_queue.name == "reports"
      assert Connection.decode(connection, info.input) == [:daily]
      assert info.workflow_run_timeout.seconds == 300

      assert schedule.policies.overlap_policy == :SCHEDULE_OVERLAP_POLICY_SKIP
      assert schedule.policies.pause_on_failure

      assert schedule.state.notes == "created by test"
      assert schedule.state.paused
      # A remaining-action budget is what makes a Schedule limited; callers should not have to say
      # so twice.
      assert schedule.state.limited_actions
      assert schedule.state.remaining_actions == 3
    end

    test "generates a Workflow ID when the action omits one" do
      connection = connection(fn _ -> {:ok, %WS.CreateScheduleResponse{}} end)

      schedule =
        Spec.to_proto([action: [workflow: "wf", task_queue: "queue"]], connection)

      assert {:start_workflow, info} = schedule.action.action
      assert byte_size(info.workflow_id) > 0
    end

    test "converts structured calendars from integers, ranges, and tuples" do
      connection = connection(fn _ -> {:ok, %WS.CreateScheduleResponse{}} end)

      schedule =
        Spec.to_proto(
          [spec: [structured_calendars: [[hour: 9, minute: 0..30//15, day_of_week: {1, 5}]]]],
          connection
        )

      assert [calendar] = schedule.spec.structured_calendar
      assert calendar.hour == [%V1.Range{start: 9, end: 9, step: 1}]
      assert calendar.minute == [%V1.Range{start: 0, end: 30, step: 15}]
      assert calendar.day_of_week == [%V1.Range{start: 1, end: 5, step: 1}]
    end

    test "passes a generated Schedule through unchanged" do
      connection = connection(fn _ -> {:ok, %WS.CreateScheduleResponse{}} end)
      built = %V1.Schedule{spec: %V1.ScheduleSpec{cron_string: ["* * * * *"]}}

      assert Spec.to_proto(built, connection) == built
    end

    test "round-trips a Schedule back to editable data" do
      connection = connection(fn _ -> {:ok, %WS.CreateScheduleResponse{}} end)

      original =
        Spec.to_proto(
          [
            spec: [intervals: [{1, :hour}], timezone: "UTC"],
            action: [workflow: "wf", task_queue: "queue", id: "w1"],
            policies: [overlap_policy: :SCHEDULE_OVERLAP_POLICY_SKIP],
            state: [note: "n", paused: true]
          ],
          connection
        )

      data = Spec.from_proto(original)

      assert data.spec.timezone == "UTC"
      assert data.spec.intervals == [%{every: 3_600_000, offset: nil}]
      assert data.policies.overlap_policy == :SCHEDULE_OVERLAP_POLICY_SKIP
      assert data.state.note == "n"
      assert data.state.paused

      assert Spec.to_proto(data, connection) == original
    end
  end

  describe "create" do
    test "converts keyword options before sending" do
      client = Schedule.new(connection(fn _ -> {:ok, %WS.CreateScheduleResponse{}} end))

      assert {:ok, %ScheduleHandle{schedule_id: "nightly"}} =
               Schedule.create(client, "nightly",
                 spec: [intervals: [{24, :hour}]],
                 action: [workflow: ReportWorkflow, task_queue: "reports"]
               )

      assert_receive {:rpc, :create_schedule, request}
      assert request.schedule_id == "nightly"
      assert [%V1.IntervalSpec{}] = request.schedule.spec.interval
      assert {:start_workflow, _} = request.schedule.action.action
    end
  end

  describe "update callbacks" do
    test "reads, transforms, and writes back with the describe conflict token" do
      existing =
        %V1.Schedule{
          spec: %V1.ScheduleSpec{cron_string: ["0 * * * *"]},
          state: %V1.ScheduleState{paused: false}
        }

      responder = fn
        %{rpc: :describe_schedule} ->
          {:ok, %WS.DescribeScheduleResponse{schedule: existing, conflict_token: "token-1"}}

        %{rpc: :update_schedule} ->
          {:ok, %WS.UpdateScheduleResponse{}}
      end

      handle = ScheduleHandle.new(connection(responder), "nightly")

      assert {:ok, %WS.UpdateScheduleResponse{}} =
               ScheduleHandle.update(handle, fn %{schedule: schedule} = input ->
                 assert schedule.state.paused == false
                 assert input.conflict_token == "token-1"
                 put_in(schedule.state.paused, true)
               end)

      assert_receive {:rpc, :describe_schedule, _}
      assert_receive {:rpc, :update_schedule, request}
      assert request.schedule.state.paused
      assert request.schedule.spec.cron_string == ["0 * * * *"]
      # The write is conditional on the state that was read.
      assert request.conflict_token == "token-1"
    end

    test ":no_update skips the write entirely" do
      responder = fn
        %{rpc: :describe_schedule} ->
          {:ok, %WS.DescribeScheduleResponse{schedule: %V1.Schedule{}}}

        %{rpc: :update_schedule} ->
          flunk("update must not be sent when the callback declines")
      end

      handle = ScheduleHandle.new(connection(responder), "nightly")

      assert {:ok, :no_update} = ScheduleHandle.update(handle, fn _ -> :no_update end)
      assert_receive {:rpc, :describe_schedule, _}
      refute_receive {:rpc, :update_schedule, _}
    end

    test "a failed describe stops before writing" do
      responder = fn
        %{rpc: :describe_schedule} -> {:error, :unavailable}
        %{rpc: :update_schedule} -> flunk("update must not be sent after a failed read")
      end

      handle = ScheduleHandle.new(connection(responder), "nightly")

      assert {:error, :unavailable} = ScheduleHandle.update(handle, fn _ -> %V1.Schedule{} end)
      refute_receive {:rpc, :update_schedule, _}
    end

    test "a replacement Schedule still works without a callback" do
      handle =
        ScheduleHandle.new(
          connection(fn _ -> {:ok, %WS.UpdateScheduleResponse{}} end),
          "nightly"
        )

      assert {:ok, _} =
               ScheduleHandle.update(handle,
                 spec: [cron_strings: ["@daily"]],
                 action: [workflow: "wf", task_queue: "q"]
               )

      assert_receive {:rpc, :update_schedule, request}
      assert request.schedule.spec.cron_string == ["@daily"]
    end
  end

  describe "backfill" do
    test "accepts one keyword window and a list of them" do
      handle =
        ScheduleHandle.new(
          connection(fn _ -> {:ok, %WS.PatchScheduleResponse{}} end),
          "nightly"
        )

      assert {:ok, _} =
               ScheduleHandle.backfill(handle,
                 start_time: ~U[2026-01-01 00:00:00Z],
                 end_time: ~U[2026-01-02 00:00:00Z]
               )

      assert_receive {:rpc, :patch_schedule, request}
      assert [%V1.BackfillRequest{} = backfill] = request.patch.backfill_request
      assert backfill.start_time.seconds == DateTime.to_unix(~U[2026-01-01 00:00:00Z])

      assert {:ok, _} =
               ScheduleHandle.backfill(handle, [
                 [start_time: ~U[2026-01-01 00:00:00Z], end_time: ~U[2026-01-02 00:00:00Z]],
                 [start_time: ~U[2026-02-01 00:00:00Z], end_time: ~U[2026-02-02 00:00:00Z]]
               ])

      assert_receive {:rpc, :patch_schedule, request}
      assert length(request.patch.backfill_request) == 2
    end
  end

  describe "pagination" do
    test "streams every page, following the token lazily" do
      pages = %{
        <<>> => {["a", "b"], "page-2"},
        "page-2" => {["c"], <<>>}
      }

      responder = fn input ->
        {ids, next} = Map.fetch!(pages, input.request.next_page_token)

        {:ok,
         %WS.ListSchedulesResponse{
           schedules: Enum.map(ids, &%V1.ScheduleListEntry{schedule_id: &1}),
           next_page_token: next
         }}
      end

      client = Schedule.new(connection(responder))

      assert client |> Schedule.stream() |> Enum.map(& &1.schedule_id) == ["a", "b", "c"]
    end

    test "stops fetching once the consumer stops demanding" do
      responder = fn input ->
        send(self(), {:page_fetched, input.request.next_page_token})

        {:ok,
         %WS.ListSchedulesResponse{
           schedules: [%V1.ScheduleListEntry{schedule_id: "a"}],
           next_page_token: "more"
         }}
      end

      client = Schedule.new(connection(responder))

      assert client |> Schedule.stream() |> Enum.take(1) |> length() == 1

      assert_receive {:page_fetched, <<>>}
      # A lazy stream must not have pulled the second page for a single-entry demand.
      refute_receive {:page_fetched, "more"}
    end
  end
end
