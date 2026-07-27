defmodule Temporal.Client.PaginationTest do
  use ExUnit.Case, async: true

  alias Temporal.Client.{Activity, Connection, Workflow}

  defmodule RpcInterceptor do
    @moduledoc false

    def intercept(:client_rpc, input, _next, {owner, responder}) do
      send(owner, {:rpc, input.rpc, input.request})
      responder.(input)
    end
  end

  defp connection(responder) do
    %Connection{
      channel: nil,
      target: "localhost:7233",
      namespace: "ns",
      identity: "client",
      interceptors: [{RpcInterceptor, {self(), responder}}]
    }
  end

  defp paging_responder(entry_builder) do
    fn %{request: request} ->
      {ids, next} =
        case request.next_page_token do
          <<>> -> {["a", "b"], "page2"}
          "page2" -> {["c", "d"], "page3"}
          "page3" -> {["e"], <<>>}
        end

      {:ok, %{executions: Enum.map(ids, entry_builder), next_page_token: next}}
    end
  end

  defp workflow_paging_responder, do: paging_responder(&workflow_entry/1)

  defp activity_paging_responder, do: paging_responder(&activity_entry/1)

  defp workflow_entry(workflow_id) do
    %Temporal.Api.Workflow.V1.WorkflowExecutionInfo{
      execution: %Temporal.Api.Common.V1.WorkflowExecution{
        workflow_id: workflow_id,
        run_id: "run-#{workflow_id}"
      }
    }
  end

  defp activity_entry(activity_id) do
    %Temporal.Api.Activity.V1.ActivityExecutionListInfo{activity_id: activity_id}
  end

  describe "Workflow.stream/3" do
    test "yields every entry across pages exactly once, in order" do
      client = Workflow.new(connection(workflow_paging_responder()))

      assert Enum.map(Workflow.stream(client), & &1.workflow_id) == ~w(a b c d e)
    end

    test "is lazy: demanding less than one page issues one RPC" do
      client = Workflow.new(connection(workflow_paging_responder()))

      assert [%{workflow_id: "a"}] = Enum.take(Workflow.stream(client), 1)

      assert_received {:rpc, :list_workflow_executions, _}
      refute_received {:rpc, :list_workflow_executions, _}
    end

    test "passes the query through to every page" do
      client = Workflow.new(connection(workflow_paging_responder()))

      Enum.to_list(Workflow.stream(client, ~s(WorkflowType = "X")))

      for _ <- 1..3 do
        assert_received {:rpc, :list_workflow_executions, request}
        assert request.query == ~s(WorkflowType = "X")
      end
    end

    test "terminates cleanly on an empty result" do
      client =
        Workflow.new(connection(fn _input -> {:ok, %{executions: [], next_page_token: <<>>}} end))

      assert Enum.to_list(Workflow.stream(client)) == []
    end

    test "raises on a failed page, naming the reason" do
      client =
        Workflow.new(
          connection(fn _input -> {:error, %GRPC.RPCError{status: 3, message: "bad query"}} end)
        )

      assert_raise RuntimeError, ~r/listing Temporal Workflow Executions failed/, fn ->
        Enum.to_list(Workflow.stream(client))
      end
    end

    test "a nil next_page_token also terminates" do
      client =
        Workflow.new(
          connection(fn _input ->
            {:ok, %{executions: [workflow_entry("a")], next_page_token: nil}}
          end)
        )

      assert [%{workflow_id: "a"}] = Enum.to_list(Workflow.stream(client))
    end
  end

  describe "Workflow.stream_histories/3" do
    defp histories_responder do
      fn
        %{rpc: :list_workflow_executions, request: %{next_page_token: <<>>}} ->
          {:ok,
           %{
             executions: [workflow_entry("wf-1"), workflow_entry("wf-2")],
             next_page_token: <<>>
           }}

        %{rpc: :get_workflow_execution_history, request: request} ->
          {:ok,
           %{
             history: %Temporal.Api.History.V1.History{events: []},
             next_page_token: <<>>,
             raw_history: [],
             archived: false,
             workflow_id: request.execution.workflow_id
           }}
      end
    end

    test "pairs each execution with its own history" do
      client = Workflow.new(connection(histories_responder()))

      pairs = Enum.to_list(Workflow.stream_histories(client))

      assert length(pairs) == 2
      assert [{first, _history}, {second, _}] = pairs
      assert first.workflow_id == "wf-1"
      assert second.workflow_id == "wf-2"
    end

    test "is lazy in both dimensions: one execution demanded fetches one history" do
      client = Workflow.new(connection(histories_responder()))

      assert [_one] = Enum.take(Workflow.stream_histories(client), 1)

      assert_received {:rpc, :list_workflow_executions, _}
      assert_received {:rpc, :get_workflow_execution_history, _}
      refute_received {:rpc, :get_workflow_execution_history, _}
    end
  end

  describe "Activity.stream/3" do
    test "yields every entry across pages" do
      client = Activity.new(connection(activity_paging_responder()))

      assert Enum.map(Activity.stream(client), & &1.activity_id) == ~w(a b c d e)
    end

    test "is lazy" do
      client = Activity.new(connection(activity_paging_responder()))

      assert [%{activity_id: "a"}] = Enum.take(Activity.stream(client), 1)

      assert_received {:rpc, :list_activity_executions, _}
      refute_received {:rpc, :list_activity_executions, _}
    end
  end

  describe "list/3" do
    test "still returns one page so callers can page manually, with the raw response reachable" do
      client = Workflow.new(connection(workflow_paging_responder()))

      assert {:ok, %{executions: executions, next_page_token: "page2", raw: raw}} =
               Workflow.list(client)

      assert Enum.map(executions, & &1.workflow_id) == ~w(a b)
      assert [%Temporal.Api.Workflow.V1.WorkflowExecutionInfo{} | _] = raw.executions
    end
  end
end
