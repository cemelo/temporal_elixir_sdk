defmodule Temporal.Worker.DeploymentOptions do
  @moduledoc """
  Validated Worker Deployment and Versioning configuration.

  These options decide which build of your Workflow code the server routes traffic to. A malformed
  value is not a local inconvenience — it is a production routing fault, and the failure is silent:
  the Worker starts, polls happily, and takes work it should not. So the options are a struct with
  validation rather than a raw keyword list, and the validation runs at Worker start rather than at
  first poll.

      Temporal.Worker.start_link(
        deployment_options: [
          deployment_name: "payments",
          build_id: "2026-07-25.1",
          use_worker_versioning: true,
          default_versioning_behavior: :pinned
        ]
      )

  ## Per-Workflow behaviour

  A Workflow may declare its own behaviour, which overrides the default:

      use Temporal.Workflow, versioning_behavior: :pinned

  Under versioning, a Workflow with no declared behaviour and no usable default is a configuration
  error, not a default — `sdk-core` treats it the same way, because silently picking one changes
  which code a running Workflow continues on.
  """

  alias Temporal.Api.Deployment.V1.WorkerDeploymentOptions

  @behaviours [:unspecified, :pinned, :auto_upgrade]

  @behaviour_protos %{
    unspecified: :VERSIONING_BEHAVIOR_UNSPECIFIED,
    pinned: :VERSIONING_BEHAVIOR_PINNED,
    auto_upgrade: :VERSIONING_BEHAVIOR_AUTO_UPGRADE
  }

  @reserved_separator "."

  defstruct [
    :deployment_name,
    :build_id,
    use_worker_versioning: false,
    default_versioning_behavior: :unspecified
  ]

  @type versioning_behavior :: :unspecified | :pinned | :auto_upgrade

  @type t :: %__MODULE__{
          deployment_name: String.t() | nil,
          build_id: String.t() | nil,
          use_worker_versioning: boolean(),
          default_versioning_behavior: versioning_behavior()
        }

  @doc "The three versioning behaviours."
  @spec behaviours() :: [versioning_behavior()]
  def behaviours, do: @behaviours

  @doc """
  Builds and validates deployment options.

  Returns `nil` for `nil`, so a Worker that does not use deployments stays untouched.
  Raises `ArgumentError` on anything malformed.
  """
  @spec new!(nil | keyword() | map() | t()) :: t() | nil
  def new!(nil), do: nil
  def new!(%__MODULE__{} = options), do: validate!(options)

  def new!(options) when is_list(options) or is_map(options) do
    fields = Map.new(options)
    known = Map.keys(%__MODULE__{}) -- [:__struct__]
    unknown = Map.keys(fields) -- known

    if unknown != [] do
      raise ArgumentError,
            ":deployment_options contains unknown keys: #{inspect(unknown)}. " <>
              "Expected any of #{inspect(known)}."
    end

    validate!(struct(__MODULE__, fields))
  end

  @doc "Validates options, returning them unchanged or raising."
  @spec validate!(t()) :: t()
  def validate!(%__MODULE__{} = options) do
    validate_behaviour!(options.default_versioning_behavior)
    validate_versioning!(options)
    validate_name!(options.deployment_name, :deployment_name)
    validate_name!(options.build_id, :build_id)
    options
  end

  @doc "Converts to the protobuf message the poll and completion requests carry."
  @spec to_proto(nil | t()) :: WorkerDeploymentOptions.t() | nil
  def to_proto(nil), do: nil

  def to_proto(%__MODULE__{} = options) do
    %WorkerDeploymentOptions{
      deployment_name: options.deployment_name || "",
      build_id: options.build_id || "",
      worker_versioning_mode:
        if(options.use_worker_versioning,
          do: :WORKER_VERSIONING_MODE_VERSIONED,
          else: :WORKER_VERSIONING_MODE_UNVERSIONED
        )
    }
  end

  @doc "Converts a behaviour atom to its protobuf enum."
  @spec behavior_to_proto(versioning_behavior()) :: atom()
  def behavior_to_proto(behaviour) when behaviour in @behaviours,
    do: Map.fetch!(@behaviour_protos, behaviour)

  @doc """
  Resolves the behaviour for a Workflow, given its declaration and the Worker default.

  Raises when versioning is on and neither supplies one — silently choosing would decide which
  code a running Workflow continues on.
  """
  @spec resolve_behavior!(nil | t(), versioning_behavior() | nil, module()) :: atom()
  def resolve_behavior!(nil, _declared, _workflow), do: behavior_to_proto(:unspecified)

  def resolve_behavior!(%__MODULE__{use_worker_versioning: false}, _declared, _workflow),
    do: behavior_to_proto(:unspecified)

  def resolve_behavior!(%__MODULE__{} = options, declared, workflow) do
    case declared || options.default_versioning_behavior do
      :unspecified ->
        raise ArgumentError, """
        #{inspect(workflow)} has no versioning behaviour, but this Worker uses Worker Versioning.

        Declare one on the Workflow:

            use Temporal.Workflow, versioning_behavior: :pinned

        or set :default_versioning_behavior on the Worker's :deployment_options.
        """

      behaviour ->
        behavior_to_proto(behaviour)
    end
  end

  defp validate_behaviour!(behaviour) when behaviour in @behaviours, do: :ok

  defp validate_behaviour!(behaviour) do
    raise ArgumentError,
          ":default_versioning_behavior must be one of #{inspect(@behaviours)}, " <>
            "got: #{inspect(behaviour)}"
  end

  defp validate_versioning!(%__MODULE__{use_worker_versioning: true} = options) do
    if blank?(options.deployment_name) or blank?(options.build_id) do
      raise ArgumentError,
            ":use_worker_versioning requires both :deployment_name and :build_id"
    end
  end

  defp validate_versioning!(%__MODULE__{default_versioning_behavior: behaviour})
       when behaviour != :unspecified do
    raise ArgumentError,
          ":default_versioning_behavior is #{inspect(behaviour)} but :use_worker_versioning is " <>
            "false, which would silently do nothing. Set :use_worker_versioning to true."
  end

  defp validate_versioning!(_options), do: :ok

  defp validate_name!(nil, _field), do: :ok

  defp validate_name!(value, field) when is_binary(value) do
    cond do
      blank?(value) ->
        raise ArgumentError, "#{inspect(field)} must not be empty"

      String.contains?(value, @reserved_separator) ->
        raise ArgumentError,
              "#{inspect(field)} must not contain #{inspect(@reserved_separator)}, which the " <>
                "server reserves as the deployment-name separator, got: #{inspect(value)}"

      true ->
        :ok
    end
  end

  defp validate_name!(value, field) do
    raise ArgumentError, "#{inspect(field)} must be a string, got: #{inspect(value)}"
  end

  defp blank?(nil), do: true
  defp blank?(value) when is_binary(value), do: String.trim(value) == ""
end
