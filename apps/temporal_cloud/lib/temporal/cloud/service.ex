defmodule Temporal.Cloud.Service do
  @moduledoc """
  Shared behaviour for the service-specific Cloud Operations clients.

  Each service module (`Temporal.Cloud.Namespaces`, `Temporal.Cloud.Users`, …) uses this to define
  named operations over `Temporal.Cloud.Client`, so callers name the operation rather than the
  generated request module and stub.

  Two things this adds beyond forwarding:

    * **Pagination.** Cloud list operations page with a `page_token` string. `defstream` turns one
      into a lazy `Stream` that follows the token as entries are demanded.
    * **Asynchronous operations.** Most Cloud mutations return an `AsyncOperation` that is still
      pending when the RPC returns; the resource does not exist yet. `await/3` polls one to a
      terminal state so callers do not have to write that loop.
  """

  alias Temporal.Api.Cloud.Cloudservice.V1, as: CS
  alias Temporal.Api.Cloud.Operation.V1.AsyncOperation

  @failed_states [:STATE_FAILED, :STATE_CANCELLED, :STATE_REJECTED]

  @doc false
  defmacro __using__(_options) do
    quote do
      import Temporal.Cloud.Service, only: [defcall: 2, defcall: 3, defstream: 3]

      alias Temporal.Api.Cloud.Cloudservice.V1, as: CS
      alias Temporal.Cloud.Service
    end
  end

  @doc """
  Defines `name/2` and `name/3` forwarding to the Cloud RPC named by `rpc`.

  The generated function takes a request struct or a keyword list, which is turned into the
  operation's request message.
  """
  defmacro defcall(name, rpc, request_module \\ nil) do
    quote bind_quoted: [name: name, rpc: rpc, request_module: request_module] do
      request_module = request_module || Temporal.Cloud.Service.request_module(rpc)

      def unquote(name)(client, request \\ [], options \\ []) do
        Temporal.Cloud.Service.call(
          client,
          unquote(rpc),
          unquote(request_module),
          request,
          options
        )
      end
    end
  end

  @doc """
  Defines `name/1` and `name/2` returning a lazy `Stream` over every page of `rpc`.

  `field` names the repeated field holding the page's entries.
  """
  defmacro defstream(name, rpc, field) do
    quote bind_quoted: [name: name, rpc: rpc, field: field] do
      request_module = Temporal.Cloud.Service.request_module(rpc)

      def unquote(name)(client, options \\ []) do
        Temporal.Cloud.Service.stream(
          client,
          unquote(rpc),
          unquote(request_module),
          unquote(field),
          options
        )
      end
    end
  end

  @doc false
  def request_module(rpc) do
    module =
      rpc
      |> Atom.to_string()
      |> Macro.camelize()
      |> Kernel.<>("Request")

    Module.concat(CS, module)
  end

  @doc false
  def call(client, rpc, request_module, request, options) do
    Temporal.Cloud.Client.rpc(client, client.stub, rpc, build(request_module, request), options)
  end

  @doc false
  def stream(client, rpc, request_module, field, options) do
    {page_options, rpc_options} = Keyword.split(options, [:page_size, :request])

    Stream.resource(
      fn -> {:start, ""} end,
      fn
        :done ->
          {:halt, :done}

        {_state, token} ->
          fields =
            page_options
            |> Keyword.get(:request, [])
            |> Keyword.put(:page_token, token)
            |> Keyword.put(:page_size, Keyword.get(page_options, :page_size, 100))

          case call(client, rpc, request_module, fields, rpc_options) do
            {:ok, response} ->
              next = Map.get(response, :next_page_token)
              entries = Map.get(response, field, [])
              {entries, if(next in [nil, ""], do: :done, else: {:more, next})}

            {:error, reason} ->
              raise "Cloud Operations #{rpc} failed: #{inspect(reason)}"
          end
      end,
      fn _state -> :ok end
    )
  end

  @doc """
  Polls an asynchronous Cloud operation until it reaches a terminal state.

  Accepts an `AsyncOperation`, an operation ID, or any response carrying an `:async_operation`, so
  the result of a mutation can be piped straight in. Returns `{:ok, operation}` once fulfilled,
  `{:error, {:operation_failed, operation}}` when the server reports failure or cancellation, and
  `{:error, :timeout}` if `:timeout` elapses first.

  The server's own `check_duration` sets the polling interval, bounded by `:min_interval`.
  """
  @spec await(struct(), term(), keyword()) ::
          {:ok, AsyncOperation.t()} | {:error, term()}
  def await(client, operation, options \\ []) do
    deadline = System.monotonic_time(:millisecond) + Keyword.get(options, :timeout, 300_000)
    poll(client, operation_id!(operation), deadline, options)
  end

  defp poll(client, id, deadline, options) do
    case call(
           client,
           :get_async_operation,
           CS.GetAsyncOperationRequest,
           [async_operation_id: id],
           options
         ) do
      {:ok, %{async_operation: operation}} ->
        settle(client, operation, id, deadline, options)

      {:error, _reason} = error ->
        error
    end
  end

  defp settle(
         _client,
         %AsyncOperation{state: :STATE_FULFILLED} = operation,
         _id,
         _deadline,
         _options
       ),
       do: {:ok, operation}

  defp settle(_client, %AsyncOperation{state: state} = operation, _id, _deadline, _options)
       when state in @failed_states,
       do: {:error, {:operation_failed, operation}}

  defp settle(client, operation, id, deadline, options) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {:error, :timeout}
    else
      interval =
        operation
        |> check_interval(Keyword.get(options, :min_interval, 1_000))
        |> min(remaining)

      Process.sleep(interval)
      poll(client, id, deadline, options)
    end
  end

  defp check_interval(%AsyncOperation{check_duration: %{seconds: seconds, nanos: nanos}}, minimum)
       when seconds > 0 or nanos > 0,
       do: max(seconds * 1_000 + div(nanos, 1_000_000), minimum)

  defp check_interval(_operation, minimum), do: minimum

  defp operation_id!(%AsyncOperation{id: id}), do: id
  defp operation_id!(id) when is_binary(id), do: id

  defp operation_id!(%{async_operation: %AsyncOperation{id: id}}), do: id

  defp operation_id!(other) do
    raise ArgumentError,
          "expected an AsyncOperation, an operation ID, or a response carrying one, got: " <>
            inspect(other)
  end

  defp build(_module, request) when is_struct(request), do: request
  defp build(module, fields) when is_list(fields), do: struct!(module, fields)
  defp build(module, fields) when is_map(fields), do: struct!(module, fields)
end
