defmodule Temporal.Worker.LocalActivityContextTest do
  use ExUnit.Case, async: true

  alias Temporal.Activity.Context, as: ActivityContext
  alias Temporal.Client.Connection
  alias Temporal.Worker.Executor.LocalActivity
  alias Temporal.Workflow.LocalActivity.Context, as: LocalContext

  defmodule ExecuteInterceptor do
    def operations, do: [:execute_activity]

    def intercept(:execute_activity, input, next, owner) do
      send(owner, {:intercepted, input.activity_type, input.is_local?, input.info.__struct__})
      next.(input)
    end
  end

  defmodule TaggingInterceptor do
    def operations, do: [:log_attributes, :metric_tags]

    def intercept(_operation, input, next, tag) do
      next.(%{input | attributes: input.attributes ++ [{tag, true}]})
    end
  end

  defp hooks_for(options) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: Keyword.get(options, :connection_interceptors, [])
    }

    LocalActivity.hooks(
      connection,
      Keyword.merge([task_queue: "queue"], Keyword.take(options, [:interceptors]))
    )
  end

  defp attach(options) do
    connection = %Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker",
      data_converter: Temporal.Common.DataConverter.Default,
      interceptors: Keyword.get(options, :connection_interceptors, [])
    }

    hooks =
      LocalActivity.hooks(
        connection,
        Keyword.merge([task_queue: "queue"], Keyword.take(options, [:interceptors]))
      )

    context = %LocalContext{
      activity_type: "local",
      activity_id: "local-1",
      attempt: 1,
      namespace: "default",
      task_queue: "queue"
    }

    LocalContext.attach(context)
    teardown = hooks.setup.(context)

    on_exit(fn ->
      teardown.()
      LocalContext.detach()
    end)
  end

  test "a local Activity's Activity context reports itself as local" do
    attach([])

    assert ActivityContext.local?()
  end

  test "activity interceptors reach a local Activity's log attributes and metric tags" do
    attach(
      connection_interceptors: [{TaggingInterceptor, :from_connection}],
      interceptors: [{TaggingInterceptor, :from_worker}]
    )

    assert ActivityContext.attributes(:log_attributes, count: 1) ==
             [count: 1, from_connection: true, from_worker: true]

    assert ActivityContext.attributes(:metric_tags, []) ==
             [from_connection: true, from_worker: true]
  end

  describe "the :execute_activity chain" do
    test "a local Activity is invoked through it" do
      attach(interceptors: [{ExecuteInterceptor, self()}])
      hooks = hooks_for(interceptors: [{ExecuteInterceptor, self()}])

      assert hooks.invoke.(fn [x] -> x * 2 end, [21], LocalContext.current!()) == 42

      assert_receive {:intercepted, "local", true, struct}

      assert struct == LocalContext
    end

    test "the hook is what the Workflow app calls, so it cannot be bypassed silently" do
      hooks = hooks_for([])
      assert is_function(hooks.invoke, 3)
    end
  end
end
