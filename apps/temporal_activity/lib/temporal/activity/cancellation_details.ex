defmodule Temporal.Activity.CancellationDetails do
  @moduledoc """
  Why an Activity was asked to stop.

  Cancellation is not one thing. An Activity whose Workflow cancelled it, one whose Worker is
  shutting down, and one whose execution the server no longer knows about all need different
  handling — the first should compensate, the second should checkpoint and exit, the third should
  give up immediately. Reporting all three as a boolean forces every Activity to guess.

  ## Flags, not a single reason

  The six causes are **independent booleans**, and more than one can be true at once. That is not a
  modelling preference: it is what `sdk-core` emits and what the TypeScript SDK's
  `ActivityCancellationDetails` exposes. A local timeout, for instance, arrives as
  `not_found: true` *and* `timed_out: true` together, because the Activity both ran out of time and
  no longer exists server-side. Collapsing that into one atom made Activity code ported from
  another SDK — code that branches on `notFound` — silently never fire.

    * `:cancel_requested` — the Workflow (or a client) requested cancellation
    * `:not_found` — the server does not recognise this execution
    * `:timed_out` — a heartbeat or execution timeout elapsed
    * `:worker_shutdown` — the Worker is draining
    * `:paused` — the Activity was paused by an operator
    * `:reset` — the Workflow was reset

  `reason` remains, and is derived from the flags rather than stored independently: it is the
  single most specific cause, for code and log lines that want one word. Constructing from a
  reason sets the matching flags, so `reason`-shaped code keeps working unchanged.

  `Temporal.Testing.MockActivityEnvironment` accepts the same struct, so a test asserting on
  `:worker_shutdown` is asserting on the value production actually emits.

  `:paused` and `:reset` are also reported *outwards*: an Activity that stops for either reason is
  failed with a typed `Temporal.Failure.ApplicationError` — `"ActivityPause"` or `"ActivityReset"`
  — rather than reported as a bare cancellation, so the Workflow and the UI can tell an operator
  pause apart from a Workflow cancelling the Activity.
  """

  @reasons [:cancel_requested, :not_found, :timed_out, :worker_shutdown, :paused, :reset]

  # The first true flag becomes the canonical reason.
  @precedence [:cancel_requested, :reset, :paused, :timed_out, :worker_shutdown, :not_found]

  @implied %{timed_out: [:not_found]}

  @aliases %{requested: :cancel_requested, cancel: :cancel_requested}

  defstruct reason: :cancel_requested,
            message: nil,
            cancel_requested: false,
            not_found: false,
            timed_out: false,
            worker_shutdown: false,
            paused: false,
            reset: false

  @type reason ::
          :cancel_requested | :not_found | :timed_out | :worker_shutdown | :paused | :reset

  @type t :: %__MODULE__{
          reason: reason(),
          message: String.t() | nil,
          cancel_requested: boolean(),
          not_found: boolean(),
          timed_out: boolean(),
          worker_shutdown: boolean(),
          paused: boolean(),
          reset: boolean()
        }

  @doc "The six canonical reasons, which are also the six flag names."
  @spec reasons() :: [reason()]
  def reasons, do: @reasons

  @doc """
  Builds details from a reason atom, a keyword list or map, or an existing struct.

  Accepts either shape: `new!(:paused)` and `new!(paused: true)` produce the same value, and
  `new!(not_found: true, timed_out: true)` produces both flags with `reason: :timed_out`.

  Raises `ArgumentError` on an unrecognised reason. Strictness is the point: a test that cancels
  with a typo would otherwise pass against a value production never produces.
  """
  @spec new!(reason() | keyword() | map() | t()) :: t()
  def new!(%__MODULE__{} = details) do
    validate_reason!(details.reason)
    normalize(details)
  end

  def new!(reason) when is_atom(reason), do: new!(%{reason: reason})

  def new!(fields) when is_list(fields) or is_map(fields) do
    fields = Map.new(fields)
    flags = fields |> Map.take(@reasons) |> Map.new(fn {name, set?} -> {name, set? == true} end)

    seed =
      case Map.fetch(fields, :reason) do
        {:ok, reason} -> reason |> canonical() |> validate_reason!() |> flags_for()
        :error when map_size(flags) > 0 -> %{}
        :error -> flags_for(:cancel_requested)
      end

    %__MODULE__{message: Map.get(fields, :message)}
    |> struct(seed)
    |> struct(flags)
    |> imply()
    |> derive_reason()
  end

  @doc """
  Builds details from any term, without raising.

  For the internal `{:temporal_activity_cancel, term}` path, where the term may be an arbitrary
  value from older code. An unrecognised term becomes `:cancel_requested` with the original
  preserved in `message`, so information is degraded rather than lost — and never turned into a
  crash on the cancellation path, which is the worst possible time to raise.
  """
  @spec from_term(term()) :: t()
  def from_term(%__MODULE__{} = details), do: normalize(details)

  def from_term(nil), do: new!(:cancel_requested)

  def from_term(term) when is_atom(term) do
    reason = canonical(term)

    if reason in @reasons do
      new!(reason)
    else
      %{new!(:cancel_requested) | message: inspect(term)}
    end
  end

  def from_term(term) when is_list(term) or is_map(term) do
    new!(term)
  rescue
    ArgumentError -> %{new!(:cancel_requested) | message: inspect(term)}
  end

  def from_term(term), do: %{new!(:cancel_requested) | message: inspect(term)}

  @doc """
  Whether `details` reports `flag`.

  The direct field access works too; this exists so a flag name held in a variable does not need
  `Map.get/2` with its silent `nil` for a typo.
  """
  @spec flag?(t(), reason()) :: boolean()
  def flag?(%__MODULE__{} = details, flag) when flag in @reasons, do: Map.fetch!(details, flag)

  @doc "Every flag `details` reports, most specific first."
  @spec flags(t()) :: [reason()]
  def flags(%__MODULE__{} = details), do: Enum.filter(@precedence, &Map.fetch!(details, &1))

  @doc "A short human-readable rendering, for error messages."
  @spec describe(t()) :: String.t()
  def describe(%__MODULE__{} = details) do
    rendered =
      case flags(details) do
        [] -> to_string(details.reason)
        [single] -> to_string(single)
        many -> Enum.map_join(many, ", ", &to_string/1)
      end

    case details.message do
      nil -> rendered
      message -> "#{rendered} (#{message})"
    end
  end

  # Preserve hand-built structs from the earlier, reason-only API.
  defp normalize(%__MODULE__{} = details) do
    if Enum.any?(@reasons, &Map.fetch!(details, &1)) do
      details |> imply() |> derive_reason()
    else
      details |> struct(flags_for(details.reason)) |> imply() |> derive_reason()
    end
  end

  defp flags_for(reason), do: %{reason => true}

  defp imply(%__MODULE__{} = details) do
    Enum.reduce(@implied, details, fn {flag, implies}, acc ->
      if Map.fetch!(acc, flag), do: struct(acc, Map.new(implies, &{&1, true})), else: acc
    end)
  end

  defp derive_reason(%__MODULE__{} = details) do
    case flags(details) do
      [] -> details
      [first | _rest] -> %{details | reason: first}
    end
  end

  defp canonical(reason), do: Map.get(@aliases, reason, reason)

  defp validate_reason!(reason) when reason in @reasons, do: reason

  defp validate_reason!(reason) do
    raise ArgumentError,
          "unknown Activity cancellation reason: #{inspect(reason)}. " <>
            "Expected one of #{inspect(@reasons)}."
  end
end
