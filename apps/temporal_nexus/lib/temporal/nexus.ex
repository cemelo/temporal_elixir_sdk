defmodule Temporal.Nexus do
  @moduledoc "Defines Temporal Nexus service handlers and operation context."

  alias Temporal.Nexus.Context

  @callback execute(operation :: String.t(), input :: term(), Context.t()) ::
              {:ok, term()} | {:async, String.t()} | {:error, term()}

  @callback cancel(operation :: String.t(), operation_token :: String.t(), Context.t()) ::
              :ok | {:error, term()}

  @optional_callbacks cancel: 3

  defmacro __using__(options \\ []) do
    quote bind_quoted: [options: options] do
      @behaviour Temporal.Nexus
      @temporal_nexus_service Keyword.get(options, :service, inspect(__MODULE__))
      def __temporal_nexus_service__, do: @temporal_nexus_service
      defoverridable __temporal_nexus_service__: 0
    end
  end
end
