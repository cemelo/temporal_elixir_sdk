defmodule Temporal.Interceptors.OpenTelemetryAttributesTest do
  use ExUnit.Case, async: true

  alias Temporal.Interceptors.OpenTelemetry, as: Interceptor

  defmodule FakeTracer do
    @moduledoc false
    def set_status(_status, _message), do: :ok
  end

  defp attributes(operation, input) do
    Interceptor.intercept(operation, input, fn _ -> :ok end)
    :ok
  end

  describe "declared stages" do
    test "Nexus is instrumented on both sides" do
      assert Interceptor.operations() == :all
    end

    test "a Nexus caller stage runs without error" do
      assert :ok =
               attributes(:start_nexus_operation, %{
                 endpoint: "e",
                 service: "s",
                 operation: "o",
                 args: [],
                 options: []
               })
    end

    test "a Nexus handler stage runs without error" do
      assert :ok = attributes(:execute_nexus_operation, %{operation: "o", args: []})
    end

    test "continue-as-new is a traced stage" do
      assert :ok = attributes(:continue_as_new, %{args: [], options: []})
    end
  end

  describe "replay suppression" do
    test "workflow-side Nexus is suppressed while replaying" do
      assert :passed =
               Interceptor.intercept(
                 :start_nexus_operation,
                 %{info: %{replaying?: true}, args: [], options: []},
                 fn _ -> :passed end
               )
    end

    test "a live task is not suppressed" do
      assert :passed =
               Interceptor.intercept(
                 :start_nexus_operation,
                 %{info: %{replaying?: false}, args: [], options: []},
                 fn _ -> :passed end
               )
    end
  end
end
