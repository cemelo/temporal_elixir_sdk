import Config

config :logger, :console,
  format: "$time $metadata[$level] $message\n",
  metadata: [:temporal_namespace, :temporal_task_queue, :workflow_id, :run_id]

config :temporal_worker,
  poll_timeout: 70_000,
  rpc_timeout: 15_000
