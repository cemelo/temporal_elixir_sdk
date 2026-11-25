defmodule Temporal.Common.Retry do
  @moduledoc """
  Automatic retry of transient gRPC failures, applied to every unary RPC by default.

  Without this, every client call — start, signal, query, describe, every Schedule and Operator
  operation — is one network blip away from surfacing an error the caller has to handle itself.
  Every other Temporal SDK retries transient failures for you; this brings that behaviour here.

  ## What is retried

  Only statuses that mean "try again", never ones that carry Workflow-level meaning:

  | Retried | Not retried |
  | --- | --- |
  | `UNAVAILABLE`, `RESOURCE_EXHAUSTED`, `ABORTED`, `UNKNOWN`, `OUT_OF_RANGE`, `DATA_LOSS` | `INVALID_ARGUMENT`, `NOT_FOUND`, `ALREADY_EXISTS`, `PERMISSION_DENIED`, `FAILED_PRECONDITION`, `UNAUTHENTICATED`, `CANCELLED`, `UNIMPLEMENTED`, `DEADLINE_EXCEEDED` |
  | `INTERNAL`, only for the transient HTTP/2 shapes — see `retryable?/1` | `INTERNAL` otherwise |

  `DEADLINE_EXCEEDED` is not retried: the server may already have processed the call, so a retry
  can duplicate work that is not idempotent.

  `ALREADY_EXISTS` and `FAILED_PRECONDITION` are deliberately excluded: they carry
  `WorkflowExecutionAlreadyStarted` and Update-rejection semantics that callers pattern-match on,
  and retrying them would convert a meaningful answer into a timeout.

  ## Why retrying is safe here

  Retries happen inside `Temporal.Client.Service.rpc/5`, around a request struct that has already
  been built. `request_id` — the field the server uses to deduplicate a repeated
  `StartWorkflowExecution` — is generated when that struct is constructed, so every attempt sends
  the same one and the server collapses duplicates. Generating it per attempt would turn a retry
  into a second Workflow.

  ## Configuration

      Temporal.Client.Connection.connect(retry: false)
      Temporal.Client.Connection.connect(retry: [max_attempts: 3, max_interval: {1, :second}])
  """

  alias Temporal.Common.Telemetry

  @unknown 2
  @resource_exhausted 8
  @aborted 10
  @out_of_range 11
  @internal 13
  @unavailable 14
  @data_loss 15

  @retryable [@unknown, @resource_exhausted, @aborted, @out_of_range, @unavailable, @data_loss]

  @long_poll_rpcs [
    :poll_workflow_task_queue,
    :poll_activity_task_queue,
    :poll_nexus_task_queue,
    :poll_workflow_execution_update
  ]

  @defaults [
    max_attempts: 10,
    initial_interval_ms: 20,
    max_interval_ms: 5_000,
    multiplier: 2.0,
    max_elapsed_ms: 60_000
  ]

  # `:sleep` is how a wait is performed. It is a seam for tests, which assert the intervals the
  # policy chose instead of inferring them from elapsed time; nothing sets it in production.
  defstruct Keyword.merge(@defaults, enabled?: true, sleep: &Process.sleep/1)

  @type t :: %__MODULE__{}

  @doc "Builds a config from `connect/1`'s `:retry` option."
  @spec config(term()) :: t()
  def config(nil), do: %__MODULE__{}
  def config(false), do: %__MODULE__{enabled?: false}
  def config(true), do: %__MODULE__{}
  def config(%__MODULE__{} = config), do: config

  def config(options) when is_list(options) do
    struct!(%__MODULE__{}, Keyword.take(options, Keyword.keys(@defaults) ++ [:enabled?, :sleep]))
  end

  @doc """
  Whether a failure reason is worth retrying.

  `INTERNAL` is deliberately not in the flat list. It is ambiguous — TLS failures, compression
  failures, protobuf decode failures, server-side validation failures and transient HTTP/2 errors
  all surface as `INTERNAL` — and only the last of those is worth retrying. The only way to tell
  them apart is the message, so it is matched, exactly as the TypeScript SDK does. Retrying the
  rest would burn the whole budget on an error that will never succeed.
  """
  @spec retryable?(term()) :: boolean()
  def retryable?(%GRPC.RPCError{status: @internal, message: message}) do
    message = to_string(message)

    cond do
      message =~ ~r/RST_STREAM with code 0|Call ended without gRPC status/i -> true
      message =~ ~r/SSL alert number/i -> false
      message =~ ~r/RST_STREAM with code 2/i -> true
      true -> false
    end
  end

  def retryable?(%GRPC.RPCError{status: status}), do: status in @retryable
  def retryable?(_reason), do: false

  @doc false
  @spec long_poll?(atom(), term()) :: boolean()
  def long_poll?(rpc, _request) when rpc in @long_poll_rpcs, do: true

  def long_poll?(:get_workflow_execution_history, %{wait_new_event: true}), do: true
  def long_poll?(_rpc, _request), do: false

  @doc """
  Runs `fun`, retrying transient failures.

  Returns whatever `fun` returns. Emits `[:temporal, :client, :rpc, :retries]` when more than one
  attempt was needed, so retry pressure is observable without inflating the per-call span.
  """
  @spec run(t(), atom(), term(), (-> term())) :: term()
  def run(%__MODULE__{enabled?: false}, _rpc, _request, fun), do: fun.()

  def run(%__MODULE__{} = config, rpc, request, fun) do
    if long_poll?(rpc, request) do
      fun.()
    else
      deadline = System.monotonic_time(:millisecond) + config.max_elapsed_ms
      attempt(config, rpc, fun, 1, config.initial_interval_ms, deadline)
    end
  end

  defp attempt(config, rpc, fun, attempt_number, interval, deadline) do
    case fun.() do
      {:error, reason} = error ->
        if attempt_number < config.max_attempts and
             System.monotonic_time(:millisecond) < deadline and retryable?(reason) do
          remaining = deadline - System.monotonic_time(:millisecond)
          config.sleep.(interval |> min(remaining) |> max(0))

          attempt(
            config,
            rpc,
            fun,
            attempt_number + 1,
            min(round(interval * config.multiplier), config.max_interval_ms),
            deadline
          )
        else
          report(rpc, attempt_number)
          error
        end

      result ->
        report(rpc, attempt_number)
        result
    end
  end

  defp report(_rpc, 1), do: :ok

  defp report(rpc, attempts),
    do: Telemetry.execute([:client, :rpc, :retries], %{attempts: attempts}, %{rpc: rpc})
end
