defmodule Temporal.Testing.IntegrationGate do
  @moduledoc """
  Decides which optional ExUnit tags a run should exclude.

  End-to-end tests are only worth writing if they run. This gate makes `:integration` the default
  — a plain `mix test` starts a real ephemeral Temporal server and exercises the SDK against it,
  matching what the TypeScript SDK does on every `npm test`.

  ## Policy

  | Tag | Default | Opt in / out |
  | --- | --- | --- |
  | `:integration` | **runs** | `TEMPORAL_INTEGRATION=0` to skip |
  | `:sandbox` | skipped | `TEMPORAL_SANDBOX=1` to run |

  `:sandbox` stays opt-in because it needs Docker, which is a real environmental prerequisite.
  `:integration` needs only a downloadable binary, so it has no excuse to be off.

  ## Degradation

  If the ephemeral server cannot be obtained — offline, blocked egress — integration tests are
  excluded with a notice naming the reason. They do not fail, and they do not silently pass. The
  difference from a bare `exclude:` is that the skip is *reported*.

  ## CI

  Set `TEMPORAL_REQUIRE_INTEGRATION=1` and the graceful path becomes a hard error. Without it a CI
  job that loses network access would go green having run no integration tests at all, and the
  skip would quietly become the permanent state.
  """

  @type decision :: %{exclude: [atom()], notices: [String.t()]}

  @doc """
  Applies the policy to ExUnit and returns the decision.

  `availability` defaults to checking the real downloader; pass a zero-arity function returning
  `:ok | {:error, reason}` to override.
  """
  @spec configure((-> :ok | {:error, term()})) :: decision()
  def configure(availability \\ &Temporal.Testing.Downloader.check_available/0) do
    decision = decide(System.get_env(), availability, ExUnit.configuration())

    Enum.each(decision.notices, &IO.warn(&1, []))
    configured_excludes = Keyword.get(ExUnit.configuration(), :exclude, [])
    ExUnit.configure(exclude: decision.exclude ++ configured_excludes)

    decision
  end

  @doc """
  The pure policy decision: which tags to exclude and what to tell the user.

  Raises when `TEMPORAL_REQUIRE_INTEGRATION=1` and integration tests would not run.
  """
  @spec decide(map(), (-> :ok | {:error, term()}), keyword()) :: decision()
  def decide(env, availability, exunit_config \\ []) do
    required? = env["TEMPORAL_REQUIRE_INTEGRATION"] == "1"

    {integration_exclude, notices} =
      if opted_out?(exunit_config) do
        {[], []}
      else
        integration(env, availability, required?)
      end

    sandbox_exclude = if env["TEMPORAL_SANDBOX"] == "1", do: [], else: [:sandbox]

    %{exclude: integration_exclude ++ sandbox_exclude, notices: notices}
  end

  defp integration(%{"TEMPORAL_INTEGRATION" => "0"}, _availability, required?) do
    require!(required?, "TEMPORAL_INTEGRATION=0 was set")

    {[:integration], ["Skipping integration tests: TEMPORAL_INTEGRATION=0"]}
  end

  defp integration(_env, availability, required?) do
    case availability.() do
      :ok ->
        {[], []}

      {:error, reason} ->
        require!(required?, "the ephemeral Temporal server is unavailable: #{inspect(reason)}")

        {[:integration], ["Skipping integration tests: #{inspect(reason)}"]}
    end
  end

  defp opted_out?(config) do
    include = Keyword.get(config, :include, [])
    exclude = Keyword.get(config, :exclude, [])

    :integration in exclude and
      not Enum.any?(include, fn
        :integration -> true
        {:integration, _value} -> true
        _other -> false
      end)
  end

  defp require!(false, _detail), do: :ok

  defp require!(true, detail) do
    raise """
    Integration tests cannot run, but TEMPORAL_REQUIRE_INTEGRATION=1 demands they do.

    Reason: #{detail}

    Unset TEMPORAL_REQUIRE_INTEGRATION to allow the run to continue with integration tests skipped.
    """
  end
end
