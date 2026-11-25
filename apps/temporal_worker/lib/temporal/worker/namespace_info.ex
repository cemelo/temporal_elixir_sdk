defmodule Temporal.Worker.NamespaceInfo do
  @moduledoc """
  What a Worker learned about its Namespace from `DescribeNamespace`.

  The server advertises per-Namespace capabilities (whether it accepts Worker heartbeats, whether
  Workers should enrol in poller autoscaling) and limits (the largest payload it will accept). A
  Worker asks once, shortly after starting, and the parts of the Worker that depend on the answer
  read it from here.

  Nothing here is required for a Worker to run. Until the answer arrives — or if the call fails,
  as it does against a server that predates these fields — every capability reads as off and
  every limit as unknown, which is exactly how the Worker behaved before it asked.
  """

  defstruct capabilities: %{},
            blob_size_limit: nil,
            memo_size_limit: nil,
            completion_size_limit: nil

  @type t :: %__MODULE__{
          capabilities: %{optional(atom()) => boolean()},
          blob_size_limit: pos_integer() | nil,
          memo_size_limit: pos_integer() | nil,
          completion_size_limit: pos_integer() | nil
        }

  @registry Temporal.Worker.Registry

  @doc "Builds the info from a `DescribeNamespaceResponse`."
  @spec from_response(term()) :: t()
  def from_response(response) do
    info = Map.get(response, :namespace_info) || %{}
    limits = Map.get(info, :limits) || %{}

    capabilities =
      case Map.get(info, :capabilities) do
        %_{} = capabilities ->
          capabilities
          |> Map.from_struct()
          |> Map.drop([:__protobuf__, :__unknown_fields__])
          |> Map.filter(fn {_key, value} -> is_boolean(value) end)

        _none ->
          %{}
      end

    %__MODULE__{
      capabilities: capabilities,
      blob_size_limit: positive(Map.get(limits, :blob_size_limit_error)),
      memo_size_limit: positive(Map.get(limits, :memo_size_limit_error)),
      completion_size_limit: positive(Map.get(limits, :workflow_task_completion_size_limit_error))
    }
  end

  defp positive(value) when is_integer(value) and value > 0, do: value
  defp positive(_unset), do: nil

  @doc "Whether the Namespace advertises `capability`."
  @spec capability?(t() | nil, atom()) :: boolean()
  def capability?(%__MODULE__{capabilities: capabilities}, capability),
    do: Map.get(capabilities, capability, false) == true

  def capability?(nil, _capability), do: false

  @doc """
  The info published for the Worker with this id, or `nil` if it has not been learned.
  """
  @spec get(String.t()) :: t() | nil
  def get(worker_id) do
    case Registry.lookup(@registry, {worker_id, :namespace_info}) do
      [{_owner, %__MODULE__{} = info}] -> info
      _unknown -> nil
    end
  rescue
    ArgumentError -> nil
  end

  @doc false
  # Called by the process that owns the answer; the entry disappears with that process.
  def publish(worker_id, %__MODULE__{} = info) do
    case Registry.register(@registry, {worker_id, :namespace_info}, info) do
      {:ok, _owner} ->
        :ok

      {:error, {:already_registered, _owner}} ->
        Registry.update_value(@registry, {worker_id, :namespace_info}, fn _previous -> info end)
        :ok
    end
  end
end
