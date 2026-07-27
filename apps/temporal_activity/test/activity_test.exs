defmodule Temporal.ActivityTest do
  use ExUnit.Case, async: true

  defmodule Example do
    use Temporal.Activity, name: "example"
    def execute([value]), do: String.upcase(value)
  end

  test "Activity facade delegates execution-local APIs to its Context" do
    connection = %Temporal.Client.Connection{
      channel: nil,
      target: "test",
      namespace: "default",
      identity: "worker"
    }

    context = %Temporal.Activity.Context{
      connection: connection,
      task: %{task_token: "token"},
      namespace: "default",
      task_queue: "queue",
      identity: "worker",
      heartbeat_handler: fn _details -> :ok end
    }

    Temporal.Activity.Context.attach(context)
    on_exit(&Temporal.Activity.Context.detach/0)

    assert Temporal.Activity.info() == context
    assert :ok = Temporal.Activity.heartbeat(:progress)
    refute Temporal.Activity.cancellation_requested?()

    assert catch_throw(Temporal.Activity.do_not_complete_on_return()) ==
             {:temporal_activity_async, "token"}
  end

  test "activity macro exposes its registered type" do
    assert Example.__temporal_activity_type__() == "example"
  end
end
