defmodule Temporal.Testing.TimeSkippingWorkflowClient do
  @moduledoc """
  A Workflow client that lets the test server's clock run while it waits for a result.

  The time-skipping server keeps its clock locked for the duration of every client call, so a wait
  started by an ordinary client is a wait in real time: a Workflow that sleeps for a day takes a
  day, and the one thing the test server exists for is lost exactly when it is needed. This client
  lifts the lock around the wait and restores it afterwards, so `execute/4` and `result/3` return
  as soon as the Workflow finishes in *server* time.

  `Temporal.Testing.TestWorkflowEnvironment.workflow/1` hands one out for every environment, not
  only time-skipping ones — against a real server the unlock is simply skipped, so a test reads
  the same either way. This mirrors TypeScript's `TimeSkippingWorkflowClient`.

      client = TestWorkflowEnvironment.workflow(environment)
      {:ok, result} = TimeSkippingWorkflowClient.execute(client, SleepyWorkflow, [], options)

  Everything else on `Temporal.Client.Workflow` remains reachable through `workflow_client/1`;
  only the calls that block on a Workflow need this treatment.
  """

  alias Temporal.Testing.TestWorkflowEnvironment

  @enforce_keys [:environment, :workflow]
  defstruct [:environment, :workflow]

  @type t :: %__MODULE__{}

  @doc "Wraps an environment's Workflow client."
  @spec new(TestWorkflowEnvironment.t()) :: t()
  def new(%TestWorkflowEnvironment{} = environment) do
    %__MODULE__{
      environment: environment,
      workflow: Temporal.Client.workflow(environment.client)
    }
  end

  @doc "The wrapped `Temporal.Client.Workflow` client, for operations that do not wait."
  @spec workflow_client(t()) :: struct()
  def workflow_client(%__MODULE__{workflow: workflow}), do: workflow

  @doc "Starts a Workflow. Starting does not wait, so it is a plain delegation."
  @spec start(t(), module() | String.t(), [term()], keyword()) ::
          {:ok, Temporal.Client.WorkflowHandle.t()} | {:error, term()}
  def start(%__MODULE__{} = client, workflow, args \\ [], options),
    do: Temporal.Client.Workflow.start(client.workflow, workflow, args, options)

  @doc "Starts a Workflow and waits for its result with time skipping unlocked."
  @spec execute(t(), module() | String.t(), [term()], keyword()) ::
          {:ok, term()} | {:error, term()}
  def execute(%__MODULE__{} = client, workflow, args \\ [], options) do
    with {:ok, handle} <- start(client, workflow, args, options) do
      result(client, handle, options)
    end
  end

  @doc "A handle for an existing Workflow Execution, to be awaited with `result/3`."
  @spec get_handle(t(), String.t(), String.t(), keyword()) :: Temporal.Client.WorkflowHandle.t()
  def get_handle(%__MODULE__{} = client, workflow_id, run_id \\ "", options \\ []),
    do: Temporal.Client.Workflow.get_handle(client.workflow, workflow_id, run_id, options)

  @doc """
  Waits for a Workflow's result with time skipping unlocked.

  The handle may come from anywhere — `start/4`, `get_handle/4`, or a plain
  `Temporal.Client.Workflow` — since the unlock belongs to the environment, not the handle.
  """
  @spec result(t(), Temporal.Client.WorkflowHandle.t(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def result(%__MODULE__{} = client, handle, options \\ []),
    do: TestWorkflowEnvironment.workflow_result(client.environment, handle, options)
end
