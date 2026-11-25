defmodule Temporal.Client.TimeSkipping do
  @moduledoc """
  Builds the server-side time-skipping configuration for a Workflow or a Schedule.

  Time skipping lets the server advance a Workflow's clock over idle periods instead of waiting
  for them, which is what makes a Workflow with a thirty-day timer testable against a real server.
  The API is experimental upstream and needs a server that implements it.

      Temporal.Client.Workflow.start(client, MyWorkflow, [],
        id: "wf-1",
        task_queue: "tests",
        time_skipping_config: [enabled: true, fast_forward: [id: "ff-1", duration: {30, :day}]]
      )

  Options:

    * `:enabled` — turn time skipping on for the execution.
    * `:fast_forward` — `[id: string, duration: duration]`, one bounded skip. The id is what
      `Temporal.Client.WorkflowHandle.poll_time_skipping/3` waits on.
    * `:disable_propagation` — do not pass the configuration on to Child Workflows and
      continued runs.
    * `:max_session_skip_count` — cap on the number of skips in one session.
  """

  alias Temporal.Common.Duration
  alias Temporal.Api.Common.V1.{FastForwardConfig, TimeSkippingConfig}

  @keys [:enabled, :fast_forward, :disable_propagation, :max_session_skip_count]

  @doc """
  Converts keyword options into a `TimeSkippingConfig`.

  `nil` and an already-built `TimeSkippingConfig` pass through unchanged.
  """
  @spec config(nil | TimeSkippingConfig.t() | keyword() | map()) :: nil | TimeSkippingConfig.t()
  def config(nil), do: nil
  def config(%TimeSkippingConfig{} = config), do: config

  def config(options) when is_list(options) or is_map(options) do
    options = Map.new(options)

    case Map.keys(options) -- @keys do
      [] ->
        :ok

      unknown ->
        raise ArgumentError,
              "unknown time-skipping option(s) #{inspect(unknown)}; expected #{inspect(@keys)}"
    end

    %TimeSkippingConfig{
      enabled: Map.get(options, :enabled, false),
      fast_forward_config: fast_forward(Map.get(options, :fast_forward)),
      disable_propagation: Map.get(options, :disable_propagation, false),
      max_session_skip_count: Map.get(options, :max_session_skip_count, 0)
    }
  end

  defp fast_forward(nil), do: nil
  defp fast_forward(%FastForwardConfig{} = config), do: config

  defp fast_forward(options) do
    options = Map.new(options)

    %FastForwardConfig{
      id: to_string(Map.get(options, :id, "")),
      duration: Duration.to_proto(Map.fetch!(options, :duration))
    }
  end
end
