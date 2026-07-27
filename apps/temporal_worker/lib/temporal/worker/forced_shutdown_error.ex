defmodule Temporal.Worker.ForcedShutdownError do
  @moduledoc """
  Raised when a Worker's force-shutdown phase expires with work still alive.

  Reaching this means graceful drain did not finish, the force phase killed what it could, and the
  Worker still would not come down. The surviving processes are named because "shutdown timed out"
  on its own tells an operator nothing about which Activity to go and look at.
  """

  defexception [:message, :tasks]

  @impl true
  def exception(options) do
    tasks = Keyword.get(options, :tasks, [])

    %__MODULE__{
      tasks: tasks,
      message:
        "Worker force shutdown expired with #{length(tasks)} process(es) still alive: " <>
          Enum.map_join(tasks, ", ", &inspect/1)
    }
  end
end
