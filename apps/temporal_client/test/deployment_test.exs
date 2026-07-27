defmodule Temporal.Client.DeploymentTest do
  @moduledoc "Worker Deployment routing, conflict tokens, metadata, and pagination."

  use ExUnit.Case, async: true

  alias Temporal.Api.Deployment.V1
  alias Temporal.Api.Workflowservice.V1, as: WS
  alias Temporal.Client.{Connection, Deployment}

  defmodule Responder do
    def operations, do: [:client_rpc]

    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request})
      responder.(input)
    end
  end

  defp client(responder) do
    Deployment.new(%Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "client-id",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: [{Responder, {self(), responder}}]
    })
  end

  defp describe_response(token \\ "token-1") do
    {:ok,
     %WS.DescribeWorkerDeploymentResponse{
       conflict_token: token,
       worker_deployment_info: %V1.WorkerDeploymentInfo{name: "orders"}
     }}
  end

  describe "routing" do
    test "reads the conflict token before setting the current Version" do
      responder = fn
        %{rpc: :describe_worker_deployment} ->
          describe_response()

        %{rpc: :set_worker_deployment_current_version} ->
          {:ok, %WS.SetWorkerDeploymentCurrentVersionResponse{}}
      end

      assert {:ok, _} = Deployment.set_current_version(client(responder), "orders", "build-42")

      assert_receive {:rpc, :describe_worker_deployment, describe}
      assert describe.deployment_name == "orders"

      assert_receive {:rpc, :set_worker_deployment_current_version, request}
      assert request.deployment_name == "orders"
      assert request.build_id == "build-42"
      # The write is conditional on the description that was read.
      assert request.conflict_token == "token-1"
      assert request.identity == "client-id"
    end

    test "an explicit conflict token skips the read" do
      responder = fn
        %{rpc: :describe_worker_deployment} ->
          flunk("an explicit token must not trigger a read")

        %{rpc: :set_worker_deployment_current_version} ->
          {:ok, %WS.SetWorkerDeploymentCurrentVersionResponse{}}
      end

      assert {:ok, _} =
               Deployment.set_current_version(client(responder), "orders", "build-42",
                 conflict_token: "supplied"
               )

      assert_receive {:rpc, :set_worker_deployment_current_version, request}
      assert request.conflict_token == "supplied"
    end

    test "an empty conflict token forces an unconditional write" do
      responder = fn
        %{rpc: :describe_worker_deployment} -> flunk("must not read")
        %{rpc: :set_worker_deployment_current_version} -> {:ok, %{}}
      end

      assert {:ok, _} =
               Deployment.set_current_version(client(responder), "orders", "b",
                 conflict_token: <<>>
               )

      assert_receive {:rpc, :set_worker_deployment_current_version, request}
      assert request.conflict_token == <<>>
    end

    test "nil unsets the current Version" do
      responder = fn
        %{rpc: :describe_worker_deployment} -> describe_response()
        %{rpc: :set_worker_deployment_current_version} -> {:ok, %{}}
      end

      assert {:ok, _} = Deployment.set_current_version(client(responder), "orders", nil)
      assert_receive {:rpc, :set_worker_deployment_current_version, request}
      assert request.build_id == ""
    end

    test "a failed describe stops before the routing change" do
      responder = fn
        %{rpc: :describe_worker_deployment} ->
          {:error, :unavailable}

        %{rpc: :set_worker_deployment_current_version} ->
          flunk("must not write after a failed read")
      end

      assert {:error, :unavailable} =
               Deployment.set_current_version(client(responder), "orders", "build-42")
    end

    test "ramps a percentage onto a Version" do
      responder = fn
        %{rpc: :describe_worker_deployment} -> describe_response()
        %{rpc: :set_worker_deployment_ramping_version} -> {:ok, %{}}
      end

      assert {:ok, _} =
               Deployment.set_ramping_version(client(responder), "orders", "build-43", 10.0,
                 ignore_missing_task_queues: true
               )

      assert_receive {:rpc, :set_worker_deployment_ramping_version, request}
      assert request.build_id == "build-43"
      assert request.percentage == 10.0
      assert request.ignore_missing_task_queues
      assert request.conflict_token == "token-1"
    end

    test "clearing the ramp sends an empty Version and zero percentage" do
      responder = fn
        %{rpc: :describe_worker_deployment} -> describe_response()
        %{rpc: :set_worker_deployment_ramping_version} -> {:ok, %{}}
      end

      assert {:ok, _} = Deployment.clear_ramping_version(client(responder), "orders")

      assert_receive {:rpc, :set_worker_deployment_ramping_version, request}
      assert request.build_id == ""
      assert request.percentage == 0.0
    end

    test "rejects a percentage outside 0..100 before any RPC" do
      responder = fn _ -> flunk("an invalid percentage must not reach the server") end
      client = client(responder)

      for percentage <- [-1, 101, 100.1, :half] do
        assert_raise ArgumentError, ~r/between 0 and 100/, fn ->
          Deployment.set_ramping_version(client, "orders", "b", percentage)
        end
      end
    end
  end

  describe "versions" do
    test "addresses a Version by deployment name and Build ID" do
      responder = fn _ -> {:ok, %WS.DescribeWorkerDeploymentVersionResponse{}} end

      assert {:ok, _} =
               Deployment.describe_version(client(responder), "orders", "build-42",
                 report_task_queue_stats: true
               )

      assert_receive {:rpc, :describe_worker_deployment_version, request}
      assert request.deployment_version.deployment_name == "orders"
      assert request.deployment_version.build_id == "build-42"
      assert request.report_task_queue_stats
    end

    test "deletes a Version, optionally skipping drainage" do
      responder = fn _ -> {:ok, %WS.DeleteWorkerDeploymentVersionResponse{}} end

      assert {:ok, _} =
               Deployment.delete_version(client(responder), "orders", "build-42",
                 skip_drainage: true
               )

      assert_receive {:rpc, :delete_worker_deployment_version, request}
      assert request.deployment_version.build_id == "build-42"
      assert request.skip_drainage
    end

    test "encodes metadata upserts and passes removals through" do
      responder = fn _ -> {:ok, %WS.UpdateWorkerDeploymentVersionMetadataResponse{}} end
      client = client(responder)

      assert {:ok, _} =
               Deployment.update_version_metadata(client, "orders", "build-42",
                 upsert: %{owner: "payments-team"},
                 remove: ["stale"]
               )

      assert_receive {:rpc, :update_worker_deployment_version_metadata, request}
      assert request.remove_entries == ["stale"]

      assert Connection.decode_one(client.connection, request.upsert_entries["owner"]) ==
               "payments-team"
    end
  end

  describe "reachability" do
    test "asks about Build IDs, optionally scoped to Task Queues" do
      responder = fn _ -> {:ok, %WS.GetWorkerTaskReachabilityResponse{}} end

      assert {:ok, _} =
               Deployment.task_reachability(client(responder), "build-42",
                 task_queues: ["orders"],
                 reachability: :TASK_REACHABILITY_NEW_WORKFLOWS
               )

      assert_receive {:rpc, :get_worker_task_reachability, request}
      assert request.build_ids == ["build-42"]
      assert request.task_queues == ["orders"]
      assert request.reachability == :TASK_REACHABILITY_NEW_WORKFLOWS
    end
  end

  describe "pagination" do
    test "streams Deployments across pages lazily" do
      pages = %{
        <<>> => {["a", "b"], "page-2"},
        "page-2" => {["c"], <<>>}
      }

      responder = fn input ->
        {names, next} = Map.fetch!(pages, input.request.next_page_token)

        {:ok,
         %WS.ListWorkerDeploymentsResponse{
           worker_deployments:
             Enum.map(names, &%WS.ListWorkerDeploymentsResponse.WorkerDeploymentSummary{name: &1}),
           next_page_token: next
         }}
      end

      assert client(responder) |> Deployment.stream() |> Enum.map(& &1.name) == ["a", "b", "c"]
    end
  end
end
