defmodule Temporal.Client.Metrics do
  @moduledoc """
  Per-attempt gRPC request telemetry, the source of the `temporal_request*` metric family.

  Emitted once per *network attempt*, not once per logical call. A call that took four attempts to
  get past an `UNAVAILABLE` reports four requests and three failures, which is what makes
  `temporal_request_failure` a usable signal — the span around `Temporal.Client.Service.rpc/5`
  deliberately covers the whole retry loop and would report one success.

  ## Operation names

  The `operation` tag carries the PascalCase gRPC method name (`PollWorkflowTaskQueue`), because
  that is what every other SDK reports and what every shipped dashboard filters on. This module
  reads the generated service definitions at *compile* time and inverts them, so the snake_case
  atom used everywhere in Elixir is translated with a map lookup rather than a `Macro.camelize/1`
  per request.
  """

  alias Temporal.Common.{Metrics, Telemetry}

  @services [
    Temporal.Api.Workflowservice.V1.WorkflowService.Service,
    Temporal.Api.Operatorservice.V1.OperatorService.Service
  ]

  @operations (for service <- @services,
                   {name, _request, _reply, _options} <- service.__rpc_calls__(),
                   into: %{} do
                 {name |> Atom.to_string() |> Macro.underscore() |> String.to_atom(),
                  Atom.to_string(name)}
               end)

  @long_poll_rpcs [
    :poll_workflow_task_queue,
    :poll_activity_task_queue,
    :poll_nexus_task_queue,
    :poll_workflow_execution_update
  ]

  @doc "The PascalCase gRPC method name for a snake_case RPC atom."
  @spec operation(atom()) :: String.t()
  def operation(rpc) when is_atom(rpc) do
    case @operations do
      %{^rpc => name} -> name
      _unknown -> rpc |> Atom.to_string() |> Macro.camelize()
    end
  end

  @doc false
  @spec operations() :: %{atom() => String.t()}
  def operations, do: @operations

  @doc "Whether this RPC is a long poll, which decides `temporal_request` vs `temporal_long_request`."
  @spec long_poll?(atom(), term()) :: boolean()
  def long_poll?(rpc, _request) when rpc in @long_poll_rpcs, do: true
  def long_poll?(:get_workflow_execution_history, %{wait_new_event: true}), do: true
  def long_poll?(_rpc, _request), do: false

  @doc """
  Times one gRPC attempt and emits `[:temporal, :client, :request]`.

  Measurements are `%{count: 1, duration: native}`; metadata is `%{namespace:, operation:,
  long_poll?:, status:, failure_reason:}`.
  """
  @spec attempt(String.t(), atom(), term(), (-> result)) :: result when result: var
  def attempt(namespace, rpc, request, fun) do
    long_poll? = long_poll?(rpc, request)
    started = System.monotonic_time()
    result = fun.()
    duration = System.monotonic_time() - started

    {status, failure_reason} =
      case result do
        {:error, reason} -> {:error, Metrics.failure_reason(reason)}
        _result -> {:ok, nil}
      end

    Telemetry.execute(
      [:client, :request],
      %{count: 1, duration: duration},
      %{
        namespace: namespace,
        operation: operation(rpc),
        long_poll?: long_poll?,
        status: status,
        failure_reason: failure_reason
      }
    )

    result
  end
end
