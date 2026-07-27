defmodule Temporal.Nexus.EndpointTest do
  @moduledoc "Nexus Endpoint administration: conversion, optimistic updates, and pagination."

  use ExUnit.Case, async: true

  alias Temporal.Api.Nexus.V1
  alias Temporal.Api.Operatorservice.V1, as: OS
  alias Temporal.Client.{Connection, Operator}
  alias Temporal.Nexus.Endpoint

  defmodule Responder do
    def operations, do: [:client_rpc]

    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request})
      responder.(input)
    end
  end

  defp client(responder) do
    Operator.new(%Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client-id",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{Responder, {self(), responder}}]
    })
  end

  defp endpoint(version \\ 3) do
    %V1.Endpoint{
      id: "endpoint-id",
      version: version,
      spec: %V1.EndpointSpec{
        name: "payments",
        target: %V1.EndpointTarget{
          variant: {:worker, %V1.EndpointTarget.Worker{namespace: "default", task_queue: "pay"}}
        }
      }
    }
  end

  describe "create" do
    test "builds a Worker target from keyword options" do
      client = client(fn _ -> {:ok, %OS.CreateNexusEndpointResponse{endpoint: endpoint()}} end)

      assert {:ok, %V1.Endpoint{id: "endpoint-id"}} =
               Endpoint.create(client, "payments",
                 worker: [namespace: "default", task_queue: "pay"],
                 description: "handles payments"
               )

      assert_receive {:rpc, :create_nexus_endpoint, request}
      assert request.spec.name == "payments"

      assert {:worker, %V1.EndpointTarget.Worker{namespace: "default", task_queue: "pay"}} =
               request.spec.target.variant

      assert request.spec.description
    end

    test "builds an external target from a URL" do
      client = client(fn _ -> {:ok, %OS.CreateNexusEndpointResponse{endpoint: endpoint()}} end)

      assert {:ok, _} =
               Endpoint.create(client, "vendor", external: [url: "https://example.test/nexus"])

      assert_receive {:rpc, :create_nexus_endpoint, request}

      assert {:external, %V1.EndpointTarget.External{url: "https://example.test/nexus"}} =
               request.spec.target.variant
    end

    test "rejects a spec with no target or with both" do
      client = client(fn _ -> {:ok, %OS.CreateNexusEndpointResponse{}} end)

      assert_raise ArgumentError, ~r/needs a :worker or :external target/, fn ->
        Endpoint.create(client, "broken", [])
      end

      assert_raise ArgumentError, ~r/either :worker or :external, not both/, fn ->
        Endpoint.create(client, "broken",
          worker: [namespace: "default", task_queue: "q"],
          external: [url: "https://example.test"]
        )
      end
    end

    test "passes a generated spec through unchanged" do
      client = client(fn _ -> {:ok, %OS.CreateNexusEndpointResponse{endpoint: endpoint()}} end)
      spec = endpoint().spec

      assert {:ok, _} = Endpoint.create(client, "ignored", spec)
      assert_receive {:rpc, :create_nexus_endpoint, request}
      assert request.spec == spec
    end
  end

  describe "update" do
    test "sends the version that was read, making the write conditional" do
      responder = fn
        %{rpc: :get_nexus_endpoint} ->
          {:ok, %OS.GetNexusEndpointResponse{endpoint: endpoint(7)}}

        %{rpc: :update_nexus_endpoint} ->
          {:ok, %OS.UpdateNexusEndpointResponse{endpoint: endpoint(8)}}
      end

      client = client(responder)

      assert {:ok, %V1.Endpoint{version: 8}} =
               Endpoint.update(client, "endpoint-id",
                 worker: [namespace: "default", task_queue: "pay-v2"]
               )

      assert_receive {:rpc, :get_nexus_endpoint, _}
      assert_receive {:rpc, :update_nexus_endpoint, request}
      assert request.version == 7
      assert request.spec.name == "payments"

      assert {:worker, %V1.EndpointTarget.Worker{task_queue: "pay-v2"}} =
               request.spec.target.variant
    end

    test "a callback receives the current Endpoint" do
      responder = fn
        %{rpc: :get_nexus_endpoint} ->
          {:ok, %OS.GetNexusEndpointResponse{endpoint: endpoint(7)}}

        %{rpc: :update_nexus_endpoint} ->
          {:ok, %OS.UpdateNexusEndpointResponse{endpoint: endpoint(8)}}
      end

      assert {:ok, _} =
               Endpoint.update(client(responder), "endpoint-id", fn current ->
                 assert current.version == 7
                 assert current.spec.name == "payments"
                 [name: current.spec.name, external: [url: "https://example.test"]]
               end)

      assert_receive {:rpc, :update_nexus_endpoint, request}
      assert request.version == 7
      assert {:external, _} = request.spec.target.variant
    end

    test ":no_update skips the write" do
      responder = fn
        %{rpc: :get_nexus_endpoint} ->
          {:ok, %OS.GetNexusEndpointResponse{endpoint: endpoint()}}

        %{rpc: :update_nexus_endpoint} ->
          flunk("update must not be sent when the callback declines")
      end

      assert {:ok, :no_update} =
               Endpoint.update(client(responder), "endpoint-id", fn _ -> :no_update end)

      refute_receive {:rpc, :update_nexus_endpoint, _}
    end

    test "a failed read stops before writing" do
      responder = fn
        %{rpc: :get_nexus_endpoint} -> {:error, :not_found}
        %{rpc: :update_nexus_endpoint} -> flunk("update must not follow a failed read")
      end

      assert {:error, :not_found} =
               Endpoint.update(client(responder), "missing", fn _ -> [] end)
    end
  end

  describe "delete" do
    test "reads the current version first" do
      responder = fn
        %{rpc: :get_nexus_endpoint} ->
          {:ok, %OS.GetNexusEndpointResponse{endpoint: endpoint(4)}}

        %{rpc: :delete_nexus_endpoint} ->
          {:ok, %OS.DeleteNexusEndpointResponse{}}
      end

      assert {:ok, _} = Endpoint.delete(client(responder), "endpoint-id")
      assert_receive {:rpc, :delete_nexus_endpoint, request}
      assert request.version == 4
    end

    test "an explicit version skips the read" do
      responder = fn
        %{rpc: :get_nexus_endpoint} -> flunk("an explicit version must not trigger a read")
        %{rpc: :delete_nexus_endpoint} -> {:ok, %OS.DeleteNexusEndpointResponse{}}
      end

      assert {:ok, _} = Endpoint.delete(client(responder), "endpoint-id", version: 9)
      assert_receive {:rpc, :delete_nexus_endpoint, request}
      assert request.version == 9
    end
  end

  describe "pagination" do
    test "streams every page lazily" do
      pages = %{
        <<>> => {["a", "b"], "page-2"},
        "page-2" => {["c"], <<>>}
      }

      responder = fn input ->
        {ids, next} = Map.fetch!(pages, input.request.next_page_token)

        {:ok,
         %OS.ListNexusEndpointsResponse{
           endpoints: Enum.map(ids, &%V1.Endpoint{id: &1}),
           next_page_token: next
         }}
      end

      assert client(responder) |> Endpoint.stream() |> Enum.map(& &1.id) == ["a", "b", "c"]
    end

    test "finds an Endpoint by name" do
      responder = fn _input ->
        {:ok, %OS.ListNexusEndpointsResponse{endpoints: [endpoint()], next_page_token: <<>>}}
      end

      assert %V1.Endpoint{id: "endpoint-id"} =
               Endpoint.find_by_name(client(responder), "payments")

      assert is_nil(Endpoint.find_by_name(client(responder), "absent"))
    end
  end
end
