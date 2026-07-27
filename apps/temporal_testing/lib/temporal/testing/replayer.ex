defmodule Temporal.Testing.Replayer do
  @moduledoc """
  Replays recorded Event Histories against Workflow code to catch nondeterminism before deploying.

  Replay is the cheapest safety net Temporal offers: take histories real executions produced, run
  them against the code you are about to ship, and find out whether the code still makes the same
  decisions. This is the documented entry point for that — the engine lives in
  `Temporal.Worker.Replayer`, which is where the Workflow executor is.

      test "the refactor is replay-safe" do
        assert_replays MyWorkflow, File.read!("test/fixtures/history.json")
      end

  ## Bulk replay

  Two shapes, and which one you want depends on whether the histories belong to one Workflow:

    * `replay_stream/3` — one module, many histories, halting on the first mismatch. Use it to
      check a candidate build against a namespace's worth of executions of one Workflow:

          client
          |> Temporal.Client.Workflow.stream_histories(~s(WorkflowType = "MyWorkflow"))
          |> then(&Temporal.Testing.Replayer.replay_stream(MyWorkflow, &1))

    * `replay_histories/2`, `stream_histories/2`, and `replay_histories!/2` — `{workflow, history}`
      pairs, so one call covers several Workflow modules, and *every* result is reported rather
      than only the first failure. Re-exported from `Temporal.Worker.Replayer`:

          Temporal.Testing.Replayer.replay_histories!([
            {OrderWorkflow, {:file, "test/fixtures/order.json"}},
            {ShipmentWorkflow, {:file, "test/fixtures/shipment.json"}}
          ])

  Feeding either live histories is the highest-value use of this module; feeding it a directory of
  committed fixtures is the cheapest.
  """

  alias Temporal.Worker.Replayer, as: Engine

  @typedoc "See `t:Temporal.Worker.Replayer.replay_result/0`."
  @type replay_result :: Engine.replay_result()

  @doc """
  Replays `{workflow, history}` pairs — possibly of different Workflows — returning one result
  each. See `Temporal.Worker.Replayer.replay_histories/2`.
  """
  @spec replay_histories(Enumerable.t(), keyword()) :: [replay_result()]
  defdelegate replay_histories(histories, options \\ []), to: Engine

  @doc """
  The lazy form of `replay_histories/2`. See `Temporal.Worker.Replayer.stream_histories/2`.
  """
  @spec stream_histories(Enumerable.t(), keyword()) :: Enumerable.t()
  defdelegate stream_histories(histories, options \\ []), to: Engine

  @doc """
  `replay_histories/2`, raising unless every history replays. See
  `Temporal.Worker.Replayer.replay_histories!/2`.
  """
  @spec replay_histories!(Enumerable.t(), keyword()) :: [replay_result()]
  defdelegate replay_histories!(histories, options \\ []), to: Engine

  @doc """
  Replays one history. Returns `:ok` or `{:error, reason}` describing the divergence.

  Accepts a `History` struct, a list of history events, or a JSON string as exported by the
  Temporal CLI and web UI.
  """
  @spec replay_history(module(), struct() | [struct()] | binary(), keyword()) ::
          :ok | {:error, term()}
  def replay_history(workflow, history, options \\ [])

  def replay_history(workflow, json, options) when is_binary(json),
    do: Engine.replay_json(workflow, json, options)

  def replay_history(workflow, history, options),
    do: Engine.replay(workflow, history, options)

  @doc "Replays a history from a JSON file on disk."
  @spec replay_file(module(), Path.t(), keyword()) :: :ok | {:error, term()}
  def replay_file(workflow, path, options \\ []),
    do: Engine.replay_file(workflow, path, options)

  @doc """
  Replays many histories, halting on the first mismatch.

  Returns `:ok`, or `{:error, {entry, reason}}` naming the entry that failed — which matters when
  the enumerable holds thousands of histories and "one of them diverged" is not an actionable
  result.

  Entries may be histories, or `{label, history}` tuples when you want the failure identified by
  something friendlier than the history itself.
  """
  @spec replay_stream(module(), Enumerable.t(), keyword()) :: :ok | {:error, {term(), term()}}
  def replay_stream(workflow, histories, options \\ []) do
    {override, replay_options} = Keyword.pop(options, :replay)

    replay =
      override ||
        fn wf, entry ->
          history = if is_tuple(entry) and tuple_size(entry) == 2, do: elem(entry, 1), else: entry
          replay_history(wf, history, replay_options)
        end

    Enum.reduce_while(histories, :ok, fn entry, :ok ->
      case replay.(workflow, entry) do
        :ok ->
          {:cont, :ok}

        {:error, reason} ->
          label = if is_tuple(entry) and tuple_size(entry) == 2, do: elem(entry, 0), else: entry
          {:halt, {:error, {label, reason}}}
      end
    end)
  end

  @doc """
  Asserts that `workflow` replays `history`, failing with the replayer's own divergence report.

  The report names the command and field that diverged, which a bare truthiness assertion would
  discard — and that report is the only reason to run replay tests at all.
  """
  @spec assert_replays(module(), struct() | [struct()] | binary(), keyword()) :: true
  def assert_replays(workflow, history, options \\ []) do
    case replay_history(workflow, history, options) do
      :ok ->
        true

      {:error, reason} ->
        raise ExUnit.AssertionError,
          message: """
          Expected #{inspect(workflow)} to replay the given history deterministically.

          #{format_reason(reason)}\
          """
    end
  end

  defp format_reason({reason, stacktrace}) when is_list(stacktrace) do
    """
    #{format_reason(reason)}

    #{Exception.format_stacktrace(stacktrace)}\
    """
  end

  defp format_reason(%{__exception__: true} = exception),
    do: Exception.format_banner(:error, exception)

  defp format_reason(reason), do: inspect(reason, pretty: true, limit: :infinity)
end
