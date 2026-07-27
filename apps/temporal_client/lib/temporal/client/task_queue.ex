defmodule Temporal.Client.TaskQueue do
  @moduledoc "Task queue description, reachability, worker, and configuration operations."

  alias Temporal.Client.{Connection, Error, Service}
  alias Temporal.Api.Taskqueue.V1.TaskQueue
  alias Temporal.Api.Workflowservice.V1, as: WS

  @enforce_keys [:connection]
  defstruct [:connection]

  def new(%Connection{} = connection), do: %__MODULE__{connection: connection}

  def describe(client, task_queue, options \\ []) do
    request = %WS.DescribeTaskQueueRequest{
      namespace: namespace(client, options),
      task_queue: %TaskQueue{name: task_queue, kind: :TASK_QUEUE_KIND_NORMAL},
      task_queue_type: Keyword.get(options, :type, :TASK_QUEUE_TYPE_WORKFLOW),
      include_task_queue_status: Keyword.get(options, :include_status, true),
      report_stats: Keyword.get(options, :report_stats, true),
      report_pollers: Keyword.get(options, :report_pollers, true),
      report_task_reachability: Keyword.get(options, :report_task_reachability, false)
    }

    rpc(client, :describe_task_queue, request, options)
  end

  def list_partitions(client, task_queue, options \\ []) do
    request = %WS.ListTaskQueuePartitionsRequest{
      namespace: namespace(client, options),
      task_queue: %TaskQueue{name: task_queue, kind: :TASK_QUEUE_KIND_NORMAL}
    }

    rpc(client, :list_task_queue_partitions, request, options)
  end

  def update_config(client, request, options \\ []),
    do: rpc(client, :update_task_queue_config, request, options)

  def fetch_worker_config(client, request, options \\ []),
    do: rpc(client, :fetch_worker_config, request, options)

  def update_worker_config(client, request, options \\ []),
    do: rpc(client, :update_worker_config, request, options)

  def list_workers(client, request, options \\ []),
    do: rpc(client, :list_workers, request, options)

  def describe_worker(client, request, options \\ []),
    do: rpc(client, :describe_worker, request, options)

  defp namespace(client, options),
    do: Keyword.get(options, :namespace, client.connection.namespace)

  defp rpc(client, name, request, options) do
    client.connection
    |> Service.rpc(:workflow, name, request, options)
    |> Error.map(kind: :task_queue)
  end
end
