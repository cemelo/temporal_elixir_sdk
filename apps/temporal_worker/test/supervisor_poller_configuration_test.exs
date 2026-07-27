defmodule Temporal.Worker.SupervisorPollerConfigurationTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.Connection
  alias Temporal.Worker.Supervisor, as: WorkerSupervisor

  @poller_types [:workflow, :workflow_sticky, :activity, :nexus]

  defmodule TestWorkflow do
    use Temporal.Workflow, name: "supervisor-test-workflow"
    def execute(_args), do: :ok
  end

  defmodule TestActivity do
    use Temporal.Activity, name: "supervisor-test-activity"
    def execute(_args), do: :ok
  end

  defmodule TestNexusHandler do
    use Temporal.Nexus, service: "supervisor-test-nexus"
    def execute(_operation, input, _context), do: {:ok, input}
  end

  test "workflow-only registrations default to normal and sticky Workflow pollers" do
    assert poller_ids(workflows: [TestWorkflow]) == %{
             workflow: [1, 2],
             workflow_sticky: [1, 2],
             activity: [],
             nexus: []
           }
  end

  test "activity-only registrations default only to Activity pollers" do
    assert poller_ids(activities: %{"supervisor-test-activity" => TestActivity}) == %{
             workflow: [],
             workflow_sticky: [],
             activity: [1, 2],
             nexus: []
           }
  end

  test "Nexus-only registrations poll by default, like every other task type" do
    # Registering a Nexus service and then never polling for its tasks is indistinguishable from a
    # hang, so the default matches Workflows and Activities.
    assert poller_ids(nexus: [TestNexusHandler]) == %{
             workflow: [],
             workflow_sticky: [],
             activity: [],
             nexus: [1, 2]
           }
  end

  test "Nexus pollers can still be disabled explicitly" do
    assert poller_ids(nexus: [TestNexusHandler], nexus_pollers: 0) == %{
             workflow: [],
             workflow_sticky: [],
             activity: [],
             nexus: []
           }
  end

  test "Nexus pollers can be enabled when a matching handler is registered" do
    assert poller_ids(nexus: [TestNexusHandler], nexus_pollers: 1) == %{
             workflow: [],
             workflow_sticky: [],
             activity: [],
             nexus: [1]
           }
  end

  test "empty registrations create no pollers, including sticky pollers" do
    assert poller_ids([]) == %{
             workflow: [],
             workflow_sticky: [],
             activity: [],
             nexus: []
           }
  end

  test "explicit zero is valid without matching registrations" do
    assert poller_ids(workflow_pollers: 0, activity_pollers: 0, nexus_pollers: 0) == %{
             workflow: [],
             workflow_sticky: [],
             activity: [],
             nexus: []
           }
  end

  test "explicit zero disables pollers for non-empty registrations" do
    options = [
      workflows: [TestWorkflow],
      activities: [TestActivity],
      nexus: [TestNexusHandler],
      workflow_pollers: 0,
      activity_pollers: 0,
      nexus_pollers: 0
    ]

    assert poller_ids(options) == %{
             workflow: [],
             workflow_sticky: [],
             activity: [],
             nexus: []
           }
  end

  test "explicit sticky zero overrides the effective Workflow poller default" do
    assert poller_ids(workflows: [TestWorkflow], sticky_workflow_pollers: 0) == %{
             workflow: [1, 2],
             workflow_sticky: [],
             activity: [],
             nexus: []
           }
  end

  test "zero-sized and explicitly disabled caches disable sticky execution" do
    for options <- [
          [workflows: [TestWorkflow], max_cached_workflows: 0],
          [workflows: [TestWorkflow], sticky_execution: false]
        ] do
      assert poller_ids(options) == %{
               workflow: [1, 2],
               workflow_sticky: [],
               activity: [],
               nexus: []
             }

      refute :workflow_cache in child_ids(options)
    end
  end

  test "positive cache size creates one bounded Workflow cache" do
    assert :workflow_cache in child_ids(workflows: [TestWorkflow], max_cached_workflows: 7)
  end

  test "rejects invalid sticky and Workflow cache configuration" do
    for value <- [-1, 1.5, :invalid] do
      assert_raise ArgumentError, ~r/max_cached_workflows must be a non-negative integer/, fn ->
        init(workflows: [TestWorkflow], max_cached_workflows: value)
      end
    end

    assert_raise ArgumentError, ~r/sticky_execution must be a boolean/, fn ->
      init(workflows: [TestWorkflow], sticky_execution: :yes)
    end
  end

  test "rejects failure error types that could never match a failure" do
    for value <- [[:nonsense], ["RuntimeError"], [nil]] do
      assert_raise ArgumentError,
                   ~r/workflow_failure_error_types accepts :nondeterminism or exception modules/,
                   fn -> init(workflow_failure_error_types: value) end
    end

    assert_raise ArgumentError, ~r/workflow_failure_error_types must be a list/, fn ->
      init(workflow_failure_error_types: :nondeterminism)
    end
  end

  test "accepts :nondeterminism and exception modules as failure error types" do
    assert {:ok, {_flags, _children}} =
             init(
               workflow_failure_error_types: [
                 :nondeterminism,
                 Temporal.Failure.DeterminismError,
                 RuntimeError
               ]
             )
  end

  test "long-polling children terminate immediately during Worker shutdown" do
    {:ok, {_flags, children}} =
      init(
        workflows: [TestWorkflow],
        activities: [TestActivity],
        nexus: [TestNexusHandler],
        workflow_pollers: 1,
        sticky_workflow_pollers: 1,
        activity_pollers: 1,
        nexus_pollers: 1
      )

    pollers = Enum.filter(children, &match?(%{id: {Temporal.Worker.Poller, _, _}}, &1))
    assert length(pollers) == 4
    assert Enum.all?(pollers, &(&1.shutdown == :brutal_kill))
  end

  test "a Worker-owned connection is closed by the final supervision child" do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker"
    }

    {:ok, {_flags, children}} = init(connection: connection, owns_connection?: true)
    assert hd(children).id == :connection_owner
  end

  test "positive poller counts require matching registrations" do
    configurations = [
      {:workflow_pollers, [activities: [TestActivity]],
       ~r/workflow_pollers must be 0 when no Workflows are registered/},
      {:activity_pollers, [workflows: [TestWorkflow]],
       ~r/activity_pollers must be 0 when no Activities are registered/},
      {:nexus_pollers, [workflows: [TestWorkflow]],
       ~r/nexus_pollers must be 0 when no Nexus handlers are registered/}
    ]

    for {option, registrations, message} <- configurations do
      assert_raise ArgumentError, message, fn ->
        init(Keyword.put(registrations, option, 1))
      end
    end
  end

  test "positive sticky pollers require a Workflow registration" do
    assert_raise ArgumentError,
                 ~r/sticky_workflow_pollers must be 0 when no Workflows are registered/,
                 fn -> init(activities: [TestActivity], sticky_workflow_pollers: 1) end
  end

  defp child_ids(options) do
    {:ok, {_flags, children}} = init(options)
    Enum.map(children, & &1.id)
  end

  defp poller_ids(options) do
    {:ok, {_flags, children}} = init(options)
    pollers = Map.new(@poller_types, &{&1, []})

    children
    |> Enum.reduce(pollers, fn
      %{id: {Temporal.Worker.Poller, type, index}}, acc ->
        Map.update!(acc, type, &[index | &1])

      _child, acc ->
        acc
    end)
    |> Map.new(fn {type, ids} -> {type, Enum.sort(ids)} end)
  end

  defp init(options) do
    WorkerSupervisor.init(
      Keyword.merge(
        [id: "supervisor-poller-configuration-test", task_queue: "test-task-queue"],
        options
      )
    )
  end
end
