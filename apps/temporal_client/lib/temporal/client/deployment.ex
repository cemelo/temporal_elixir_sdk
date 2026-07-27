defmodule Temporal.Client.Deployment do
  @moduledoc """
  Worker Deployment and versioning administration.

  A Worker Deployment groups Workers that share a deployment name; each Worker also reports a Build
  ID, and the pair `{deployment_name, build_id}` is a Deployment Version. Routing decides which
  Version new Workflows go to: exactly one *current* Version, plus an optional *ramping* Version
  taking a percentage of new executions.

      Deployment.set_current_version(client, "orders", "build-42")
      Deployment.set_ramping_version(client, "orders", "build-43", 10.0)

  Writes that change routing are optimistic. The server hands out a conflict token with the
  deployment description, and these functions read it first and send it back, so a routing change
  racing another operator is rejected rather than silently applied on top. Pass `:conflict_token`
  explicitly to supply your own, or `conflict_token: <<>>` to force an unconditional write.
  """

  alias Temporal.Api.Deployment.V1.WorkerDeploymentVersion
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, Error, Service}

  @enforce_keys [:connection]
  defstruct [:connection]

  @type t :: %__MODULE__{connection: Connection.t()}

  @doc "Wraps a connection for Deployment operations."
  @spec new(Connection.t()) :: t()
  def new(%Connection{} = connection), do: %__MODULE__{connection: connection}

  @doc "Describes a Deployment, including its routing configuration and conflict token."
  @spec describe(t(), String.t(), keyword()) :: {:ok, struct()} | {:error, term()}
  def describe(client, deployment_name, options \\ []) do
    request = %WS.DescribeWorkerDeploymentRequest{
      namespace: namespace(client, options),
      deployment_name: deployment_name
    }

    rpc(client, :describe_worker_deployment, request, options)
  end

  @doc "Describes one Deployment Version, optionally with per-Task-Queue statistics."
  @spec describe_version(t(), String.t(), String.t(), keyword()) ::
          {:ok, struct()} | {:error, term()}
  def describe_version(client, deployment_name, build_id, options \\ []) do
    request = %WS.DescribeWorkerDeploymentVersionRequest{
      namespace: namespace(client, options),
      deployment_version: version(deployment_name, build_id),
      report_task_queue_stats: Keyword.get(options, :report_task_queue_stats, false)
    }

    rpc(client, :describe_worker_deployment_version, request, options)
  end

  @doc """
  Streams Deployments in the namespace, following pagination lazily.
  """
  @spec stream(t(), keyword()) :: Enumerable.t()
  def stream(client, options \\ []) do
    Stream.resource(
      fn -> {:start, <<>>} end,
      fn
        :done ->
          {:halt, :done}

        {_state, token} ->
          request = %WS.ListWorkerDeploymentsRequest{
            namespace: namespace(client, options),
            page_size: Keyword.get(options, :page_size, 100),
            next_page_token: token
          }

          case rpc(client, :list_worker_deployments, request, options) do
            {:ok, %{worker_deployments: entries, next_page_token: next}} ->
              {entries, if(next in [nil, <<>>], do: :done, else: {:more, next})}

            {:error, reason} ->
              raise "listing Worker Deployments failed: #{inspect(reason)}"
          end
      end,
      fn _state -> :ok end
    )
  end

  @doc """
  Routes new Workflow Executions to `build_id`.

  Pass `nil` to unset the current Version. `:ignore_missing_task_queues` and `:allow_no_pollers`
  relax the server's safety checks for a Version that is not yet serving.
  """
  @spec set_current_version(t(), String.t(), String.t() | nil, keyword()) ::
          {:ok, struct()} | {:error, term()}
  def set_current_version(client, deployment_name, build_id, options \\ []) do
    with {:ok, token} <- conflict_token(client, deployment_name, options) do
      request = %WS.SetWorkerDeploymentCurrentVersionRequest{
        namespace: namespace(client, options),
        deployment_name: deployment_name,
        build_id: build_id || "",
        conflict_token: token,
        identity: identity(client, options),
        ignore_missing_task_queues: Keyword.get(options, :ignore_missing_task_queues, false),
        allow_no_pollers: Keyword.get(options, :allow_no_pollers, false)
      }

      rpc(client, :set_worker_deployment_current_version, request, options)
    end
  end

  @doc """
  Ramps `percentage` of new Workflow Executions onto `build_id`.

  `percentage` is 0.0–100.0. Pass `nil` as the Build ID, or `0.0`, to stop ramping.
  """
  @spec set_ramping_version(t(), String.t(), String.t() | nil, float(), keyword()) ::
          {:ok, struct()} | {:error, term()}
  def set_ramping_version(client, deployment_name, build_id, percentage \\ 0.0, options \\ []) do
    validate_percentage!(percentage)

    with {:ok, token} <- conflict_token(client, deployment_name, options) do
      request = %WS.SetWorkerDeploymentRampingVersionRequest{
        namespace: namespace(client, options),
        deployment_name: deployment_name,
        build_id: build_id || "",
        percentage: percentage / 1,
        conflict_token: token,
        identity: identity(client, options),
        ignore_missing_task_queues: Keyword.get(options, :ignore_missing_task_queues, false),
        allow_no_pollers: Keyword.get(options, :allow_no_pollers, false)
      }

      rpc(client, :set_worker_deployment_ramping_version, request, options)
    end
  end

  @doc "Stops ramping without changing the current Version."
  @spec clear_ramping_version(t(), String.t(), keyword()) :: {:ok, struct()} | {:error, term()}
  def clear_ramping_version(client, deployment_name, options \\ []),
    do: set_ramping_version(client, deployment_name, nil, 0.0, options)

  @doc "Deletes a Deployment. It must have no active Versions."
  @spec delete(t(), String.t(), keyword()) :: {:ok, struct()} | {:error, term()}
  def delete(client, deployment_name, options \\ []) do
    request = %WS.DeleteWorkerDeploymentRequest{
      namespace: namespace(client, options),
      deployment_name: deployment_name,
      identity: identity(client, options)
    }

    rpc(client, :delete_worker_deployment, request, options)
  end

  @doc """
  Deletes one Deployment Version.

  `:skip_drainage` deletes without waiting for open Workflows to drain off the Version.
  """
  @spec delete_version(t(), String.t(), String.t(), keyword()) ::
          {:ok, struct()} | {:error, term()}
  def delete_version(client, deployment_name, build_id, options \\ []) do
    request = %WS.DeleteWorkerDeploymentVersionRequest{
      namespace: namespace(client, options),
      deployment_version: version(deployment_name, build_id),
      skip_drainage: Keyword.get(options, :skip_drainage, false),
      identity: identity(client, options)
    }

    rpc(client, :delete_worker_deployment_version, request, options)
  end

  @doc """
  Upserts and removes Deployment Version metadata entries.

  `:upsert` values are encoded with the connection's Data Converter; `:remove` takes keys.
  """
  @spec update_version_metadata(t(), String.t(), String.t(), keyword()) ::
          {:ok, struct()} | {:error, term()}
  def update_version_metadata(client, deployment_name, build_id, options \\ []) do
    request = %WS.UpdateWorkerDeploymentVersionMetadataRequest{
      namespace: namespace(client, options),
      deployment_version: version(deployment_name, build_id),
      upsert_entries: upsert_entries(client, Keyword.get(options, :upsert, %{})),
      remove_entries: Enum.map(Keyword.get(options, :remove, []), &to_string/1),
      identity: identity(client, options)
    }

    rpc(client, :update_worker_deployment_version_metadata, request, options)
  end

  @doc """
  Reports whether Build IDs can still be reached by new or open Workflows.

  `:task_queues` narrows the question to specific Task Queues; `:reachability` selects the
  server's reachability level.
  """
  @spec task_reachability(t(), [String.t()], keyword()) :: {:ok, struct()} | {:error, term()}
  def task_reachability(client, build_ids, options \\ []) do
    request = %WS.GetWorkerTaskReachabilityRequest{
      namespace: namespace(client, options),
      build_ids: Enum.map(List.wrap(build_ids), &to_string/1),
      task_queues: Enum.map(Keyword.get(options, :task_queues, []), &to_string/1),
      reachability: Keyword.get(options, :reachability, :TASK_REACHABILITY_UNSPECIFIED)
    }

    rpc(client, :get_worker_task_reachability, request, options)
  end

  @doc """
  Sends a generated request for an operation this module does not model.

  Kept as an escape hatch for the deployment RPCs that have no high-level shape yet; prefer the
  named functions above.
  """
  @spec rpc(t(), atom(), struct(), keyword()) :: {:ok, struct()} | {:error, term()}
  def rpc(client, operation, request, options \\ []) do
    client.connection
    |> Service.rpc(:workflow, operation, request, options)
    |> Error.map(kind: :deployment)
  end

  # Routing writes are conditional on the description that was read, unless the caller supplies a
  # token (including an empty one, which the server treats as unconditional).
  defp conflict_token(client, deployment_name, options) do
    case Keyword.fetch(options, :conflict_token) do
      {:ok, token} ->
        {:ok, token}

      :error ->
        with {:ok, description} <- describe(client, deployment_name, options) do
          {:ok, Map.get(description, :conflict_token) || <<>>}
        end
    end
  end

  defp validate_percentage!(percentage)
       when is_number(percentage) and percentage >= 0 and percentage <= 100,
       do: :ok

  defp validate_percentage!(percentage) do
    raise ArgumentError,
          "ramping percentage must be between 0 and 100, got: #{inspect(percentage)}"
  end

  defp version(deployment_name, build_id) do
    %WorkerDeploymentVersion{deployment_name: deployment_name, build_id: to_string(build_id)}
  end

  defp upsert_entries(client, entries) do
    Map.new(entries, fn {key, value} ->
      {to_string(key), Connection.encode_one(client.connection, value)}
    end)
  end

  defp namespace(client, options),
    do: Keyword.get(options, :namespace, client.connection.namespace)

  defp identity(client, options),
    do: Keyword.get(options, :identity, client.connection.identity)
end
