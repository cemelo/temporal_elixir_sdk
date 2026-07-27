defmodule Temporal.Common.LazyInterceptor do
  @moduledoc """
  An interceptor used to prove `Temporal.Common.Interceptor` tolerates an unloaded module.

  Lives in `test/support` rather than inline in the test so it compiles to a real `.beam`: the test
  unloads it and relies on the dispatcher loading it back, which is impossible for a module defined
  in an `.exs` file.
  """

  @behaviour Temporal.Common.Interceptor

  @impl true
  def operations, do: [:start_workflow]

  @impl true
  def intercept(:start_workflow, _input, _next), do: :intercepted
end
