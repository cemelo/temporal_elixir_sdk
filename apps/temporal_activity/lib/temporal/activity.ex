defmodule Temporal.Activity do
  @moduledoc """
  Defines Temporal Activities.

  Activity modules are ordinary Elixir modules. `execute/1` receives decoded arguments as a list;
  `execute/2` may additionally receive `Temporal.Activity.Context`.
  """

  @callback execute(args :: [term()]) :: term()
  @callback execute(args :: [term()], Temporal.Activity.Context.t()) :: term()
  @callback on_cancel(Temporal.Activity.Context.t()) :: term()
  @optional_callbacks execute: 1, execute: 2, on_cancel: 1

  defmacro __using__(options \\ []) do
    quote bind_quoted: [options: options] do
      @behaviour Temporal.Activity
      @temporal_activity_type Keyword.get(options, :name, inspect(__MODULE__))

      def __temporal_activity_type__, do: @temporal_activity_type
      defoverridable __temporal_activity_type__: 0
    end
  end

  def info, do: Temporal.Activity.Context.current!()
  def heartbeat(details \\ []), do: Temporal.Activity.Context.heartbeat(details)
  def cancellation_requested?, do: Temporal.Activity.Context.cancellation_requested?()
  def do_not_complete_on_return, do: Temporal.Activity.Context.do_not_complete_on_return()
end
