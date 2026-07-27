defmodule Temporal.Worker.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {Registry, keys: :unique, name: Temporal.Worker.Registry},
      # Several Workers may serve the same namespace and Task Queue, so eager dispatch needs
      # duplicate keys.
      {Registry, keys: :duplicate, name: Temporal.Worker.EagerRegistry},
      {DynamicSupervisor, strategy: :one_for_one, name: Temporal.Worker.DynamicSupervisor}
    ]

    Supervisor.start_link(children,
      strategy: :one_for_one,
      name: Temporal.Worker.ApplicationSupervisor
    )
  end
end
