defmodule Temporal.Worker.Commands do
  @moduledoc """
  Commands the server sends to a Worker, such as "cancel this Activity now".

  Normally a running Activity learns it was cancelled only when its next heartbeat comes back
  saying so, which an Activity that heartbeats rarely — or not at all — may never see. Where the
  Namespace advertises Worker commands, the server can instead push the cancellation to the
  Worker that holds the Activity.

  It does so over a Nexus task queue reserved for the purpose,
  `temporal-sys/worker-commands/<namespace>/<grouping key>`, shared by every Worker in this VM.
  Each Worker names that queue on its polls and completions so the server knows where to reach
  it, and one poller per Worker reads from it. A command names an Activity by task token; whichever
  Worker in this VM is running it is told, and a token nobody holds is answered as done, since
  the Activity is no longer running.

  The Activity sees an ordinary cancellation request, exactly as it would from a heartbeat.
  """

  require Logger

  alias Temporal.Api.Nexus.V1, as: Nexus

  alias Temporal.Api.Nexusservices.Workerservice.V1.{
    ExecuteCommandsRequest,
    ExecuteCommandsResponse
  }

  alias Temporal.Api.Taskqueue.V1.{PollerPoolInfo, TaskQueue}
  alias Temporal.Api.Worker.V1, as: W
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.Service
  alias Temporal.Worker.{Heartbeat, NamespaceInfo}

  @registry Temporal.Worker.Registry

  @doc "The control queue Workers in this VM share for `namespace`."
  @spec control_queue(String.t()) :: String.t()
  def control_queue(namespace),
    do: "temporal-sys/worker-commands/#{namespace}/#{Heartbeat.grouping_key()}"

  @doc """
  The control queue to name on a Worker's requests, or `""` when the Namespace does not send
  Worker commands (or has not said yet).
  """
  @spec control_queue_for(String.t() | nil, String.t()) :: String.t()
  def control_queue_for(worker_id, namespace) do
    if is_binary(worker_id) and
         NamespaceInfo.capability?(NamespaceInfo.get(worker_id), :worker_commands),
       do: control_queue(namespace),
       else: ""
  end

  @doc """
  Records that the calling process is running the Activity Task with this token, so a command
  naming the token can reach it. The record goes away with the process.
  """
  @spec track_activity(binary()) :: :ok
  def track_activity(task_token) when is_binary(task_token) and task_token != "" do
    _ = Registry.register(@registry, {:activity_task, task_token}, nil)
    :ok
  rescue
    ArgumentError -> :ok
  end

  def track_activity(_task_token), do: :ok

  @doc "Removes the record made by `track_activity/1`."
  @spec untrack_activity(binary()) :: :ok
  def untrack_activity(task_token) do
    Registry.unregister(@registry, {:activity_task, task_token})
    :ok
  rescue
    ArgumentError -> :ok
  end

  @doc """
  Asks the process running the Activity Task with this token to cancel.

  Returns whether a process in this VM held the token.
  """
  @spec cancel_activity(binary()) :: boolean()
  def cancel_activity(task_token) do
    case Registry.lookup(@registry, {:activity_task, task_token}) do
      [{pid, _value} | _] ->
        send(pid, {:temporal_activity_cancel, :cancel_requested})
        true

      [] ->
        false
    end
  rescue
    ArgumentError -> false
  end

  @doc """
  Executes the commands in an encoded `ExecuteCommandsRequest` and returns the encoded response,
  with one result per command in the same order.
  """
  @spec execute(binary()) :: binary()
  def execute(request_bytes) do
    %ExecuteCommandsRequest{commands: commands} = ExecuteCommandsRequest.decode(request_bytes)

    results =
      Enum.map(commands, fn
        %W.WorkerCommand{type: {:cancel_activity, %{task_token: token}}} ->
          # Success whether or not it was still running; the server asks for nothing more.
          _held? = cancel_activity(token)
          %W.WorkerCommandResult{type: {:cancel_activity, %W.CancelActivityResult{}}}

        _unknown ->
          %W.WorkerCommandResult{}
      end)

    ExecuteCommandsResponse.encode(%ExecuteCommandsResponse{results: results})
  end

  @doc false
  # Polls the control queue until the calling process's parent stops it.
  def start_link(options) do
    Task.start_link(fn -> loop(Map.new(options), 100) end)
  end

  defp loop(state, backoff) do
    request = %WS.PollNexusTaskQueueRequest{
      namespace: state.namespace,
      # Worker-command queues are not versioned, so no deployment options ride on this poll.
      task_queue: %TaskQueue{
        name: control_queue(state.namespace),
        kind: :TASK_QUEUE_KIND_WORKER_COMMANDS
      },
      identity: state.connection.identity,
      worker_instance_key: state.id,
      poller_pool_info: %PollerPoolInfo{target_pollers: 1}
    }

    case rpc(state, :poll_nexus_task_queue, request, timeout: state.connection.long_poll_timeout) do
      {:ok, %{task_token: token} = task} when token not in [nil, "", <<>>] ->
        handle(state, task)
        loop(state, 100)

      {:ok, _empty} ->
        loop(state, 100)

      {:error, reason} ->
        Logger.debug("Temporal Worker command poll failed: #{inspect(reason)}")
        Process.sleep(backoff)
        loop(state, min(backoff * 2, 10_000))
    end
  end

  @doc false
  def handle(state, task) do
    with %{variant: {:start_operation, start}} <- Map.get(task, :request),
         payload when not is_nil(payload) <- Map.get(start, :payload) do
      response = execute(payload.data || "")

      completed = %WS.RespondNexusTaskCompletedRequest{
        namespace: state.namespace,
        identity: state.connection.identity,
        task_token: task.task_token,
        response: %Nexus.Response{
          variant:
            {:start_operation,
             %Nexus.StartOperationResponse{
               variant:
                 {:sync_success,
                  %Nexus.StartOperationResponse.Sync{
                    payload: %Temporal.Api.Common.V1.Payload{data: response}
                  }}
             }}
        }
      }

      rpc(state, :respond_nexus_task_completed, completed, [])
    else
      _unexpected ->
        Logger.warning("Temporal Worker command task had no start-operation request")
        :ignored
    end
  rescue
    error ->
      Logger.warning("Temporal Worker command task failed: " <> Exception.message(error))
      :ignored
  end

  defp rpc(state, name, request, options) do
    Service.rpc(state.connection, :workflow, name, request, options)
  rescue
    error -> {:error, error}
  catch
    kind, reason -> {:error, {kind, reason}}
  end
end
