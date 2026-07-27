defmodule Temporal.Client.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_type, _args) do
    children =
      if Process.whereis(GRPC.Client.Supervisor) do
        []
      else
        [{DynamicSupervisor, strategy: :one_for_one, name: GRPC.Client.Supervisor}]
      end

    Supervisor.start_link(children,
      strategy: :one_for_one,
      name: Temporal.Client.ApplicationSupervisor
    )
  end
end
