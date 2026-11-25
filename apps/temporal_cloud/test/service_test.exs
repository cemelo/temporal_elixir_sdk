defmodule Temporal.Cloud.ServiceTest do
  @moduledoc """
  Cloud Operations service clients.

  The declaration test is the important one: every `defcall`/`defstream` names an RPC by atom, so a
  typo or a renamed proto would otherwise surface only as a runtime crash against real Cloud
  infrastructure. This checks each declaration against the generated stub instead.
  """

  use ExUnit.Case, async: true

  alias Temporal.Api.Cloud.Cloudservice.V1, as: CS
  alias Temporal.Api.Cloud.Operation.V1.AsyncOperation
  alias Temporal.Cloud.Service

  @stub CS.CloudService.Stub

  @services [
    Temporal.Cloud.Account,
    Temporal.Cloud.ApiKeys,
    Temporal.Cloud.CallerRateLimits,
    Temporal.Cloud.ConnectivityRules,
    Temporal.Cloud.CustomRoles,
    Temporal.Cloud.Namespaces,
    Temporal.Cloud.NexusEndpoints,
    Temporal.Cloud.Projects,
    Temporal.Cloud.ServiceAccounts,
    Temporal.Cloud.Users
  ]

  describe "declarations" do
    test "every service module exposes callable operations" do
      for service <- @services do
        assert Code.ensure_loaded?(service)

        operations =
          service.__info__(:functions)
          |> Enum.filter(fn {_name, arity} -> arity in [1, 2, 3] end)

        assert operations != [], "#{inspect(service)} declares no operations"
      end
    end

    test "every declared RPC exists on the generated stub with a request module" do
      exported = @stub.__info__(:functions) |> Enum.map(&elem(&1, 0)) |> MapSet.new()

      for {rpc, source} <- declarations(:defcall) ++ declarations(:defstream) do
        assert MapSet.member?(exported, rpc),
               "#{source} declares #{inspect(rpc)}, which the Cloud stub does not export"

        request = Service.request_module(rpc)

        assert Code.ensure_loaded?(request),
               "#{source} declares #{inspect(rpc)}, whose request module #{inspect(request)} is absent"
      end
    end

    test "every RPC on the generated stub is declared by some service module" do
      declared = MapSet.new(declarations(:defcall), &elem(&1, 0))

      # `get_async_operation` is reached through `Service.await/3` rather than a declaration.
      undeclared =
        @stub.__info__(:functions)
        |> Enum.map(&elem(&1, 0))
        |> Enum.uniq()
        |> Enum.filter(&Code.ensure_loaded?(Service.request_module(&1)))
        |> Enum.reject(&(&1 == :get_async_operation or MapSet.member?(declared, &1)))

      assert undeclared == [],
             "regenerating the Cloud protos added RPCs no service module wraps: " <>
               inspect(undeclared)
    end

    test "every streamed RPC is actually pageable and names a real repeated field" do
      for {rpc, field, source} <- stream_declarations() do
        response = response_module(rpc)

        assert Code.ensure_loaded?(response),
               "#{source} streams #{inspect(rpc)}, whose response module is absent"

        fields = response.__struct__() |> Map.from_struct() |> Map.keys()

        assert field in fields,
               "#{source} streams #{inspect(rpc)}.#{field}, but the response has #{inspect(fields)}"

        assert :next_page_token in fields,
               "#{source} streams #{inspect(rpc)}, which returns no page token"
      end
    end
  end

  describe "async operations" do
    test "accepts an operation, an ID, or a response carrying one" do
      operation = %AsyncOperation{id: "op-1", state: :STATE_FULFILLED}

      for input <- [operation, "op-1", %{async_operation: operation}] do
        assert {:ok, %AsyncOperation{id: "op-1"}} =
                 Service.await(stub_client(operation), input, timeout: 0)
      end
    end

    test "rejects an input that carries no operation" do
      assert_raise ArgumentError, ~r/expected an AsyncOperation/, fn ->
        Service.await(stub_client(nil), %{unrelated: true})
      end
    end

    test "reports a failed, cancelled, or rejected operation as an error" do
      for state <- [:STATE_FAILED, :STATE_CANCELLED, :STATE_REJECTED] do
        operation = %AsyncOperation{id: "op-1", state: state, failure_reason: "nope"}

        assert {:error, {:operation_failed, %AsyncOperation{state: ^state}}} =
                 Service.await(stub_client(operation), "op-1")
      end
    end

    test "gives up once the timeout elapses on a pending operation" do
      operation = %AsyncOperation{id: "op-1", state: :STATE_IN_PROGRESS}

      assert {:error, :timeout} =
               Service.await(stub_client(operation), "op-1", timeout: 0, min_interval: 1)
    end

    test "propagates a transport failure instead of looping" do
      assert {:error, :unavailable} =
               Service.await(stub_client({:error, :unavailable}), "op-1")
    end
  end

  # A client routed through a stub double instead of real Cloud infrastructure.
  defp stub_client(response) do
    %Temporal.Cloud.Client{channel: response, api_key: "key", stub: __MODULE__.StubDouble}
  end

  defmodule StubDouble do
    @moduledoc false

    alias Temporal.Api.Cloud.Cloudservice.V1, as: CS

    def get_async_operation({:error, reason}, _request, _options), do: {:error, reason}

    def get_async_operation(operation, _request, _options),
      do: {:ok, %CS.GetAsyncOperationResponse{async_operation: operation}}
  end

  defp response_module(rpc) do
    rpc
    |> Atom.to_string()
    |> Macro.camelize()
    |> Kernel.<>("Response")
    |> then(&Module.concat(CS, &1))
  end

  defp declarations(macro) do
    pattern =
      case macro do
        :defcall -> ~r/defcall\(\s*:\w+,\s*:(\w+)\s*\)/
        :defstream -> ~r/defstream\(\s*:\w+,\s*:(\w+),\s*:\w+\s*\)/
      end

    for path <- source_files(),
        [_, rpc] <- Regex.scan(pattern, File.read!(path)),
        do: {String.to_atom(rpc), Path.basename(path)}
  end

  defp stream_declarations do
    for path <- source_files(),
        [_, rpc, field] <-
          Regex.scan(~r/defstream\(\s*:\w+,\s*:(\w+),\s*:(\w+)\s*\)/, File.read!(path)),
        do: {String.to_atom(rpc), String.to_atom(field), Path.basename(path)}
  end

  defp source_files do
    Path.wildcard(Path.join([__DIR__, "..", "lib", "temporal", "cloud", "*.ex"]))
  end
end
