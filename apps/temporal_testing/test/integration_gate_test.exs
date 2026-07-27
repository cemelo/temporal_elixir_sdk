defmodule Temporal.Testing.IntegrationGateTest do
  use ExUnit.Case, async: true

  alias Temporal.Testing.IntegrationGate

  defp available, do: fn -> :ok end
  defp unavailable(reason \\ :offline), do: fn -> {:error, reason} end

  describe "default configuration" do
    test "runs integration tests and excludes sandbox" do
      decision = IntegrationGate.decide(%{}, available())

      assert decision.exclude == [:sandbox]
      assert decision.notices == []
    end

    test "sandbox is opt-in via TEMPORAL_SANDBOX=1" do
      decision = IntegrationGate.decide(%{"TEMPORAL_SANDBOX" => "1"}, available())

      assert decision.exclude == []
    end
  end

  describe "graceful degradation" do
    test "excludes integration with a notice when the server is unavailable" do
      decision = IntegrationGate.decide(%{}, unavailable())

      assert :integration in decision.exclude
      assert [notice] = decision.notices
      assert notice =~ "Skipping integration tests"
      assert notice =~ "offline"
    end

    test "the notice names the underlying reason so the skip is diagnosable" do
      decision = IntegrationGate.decide(%{}, unavailable({:temporal_download_failed, :enetdown}))

      assert [notice] = decision.notices
      assert notice =~ "temporal_download_failed"
    end
  end

  describe "TEMPORAL_INTEGRATION=0" do
    test "excludes integration without consulting availability" do
      checker = fn -> flunk("availability must not be checked when integration is disabled") end

      decision = IntegrationGate.decide(%{"TEMPORAL_INTEGRATION" => "0"}, checker)

      assert :integration in decision.exclude
      assert [notice] = decision.notices
      assert notice =~ "TEMPORAL_INTEGRATION=0"
    end
  end

  describe "CLI exclusions" do
    test "--exclude integration skips the availability check" do
      checker = fn -> flunk("availability must not be checked when --exclude integration") end

      decision = IntegrationGate.decide(%{}, checker, exclude: [:integration])

      assert decision.notices == []
    end

    test "--only integration still checks availability, since include beats exclude" do
      decision =
        IntegrationGate.decide(%{}, unavailable(),
          exclude: [:integration, :test],
          include: [integration: true]
        )

      assert [notice] = decision.notices
      assert notice =~ "Skipping integration tests"
    end

    test "an unrelated exclusion does not short-circuit the check" do
      decision = IntegrationGate.decide(%{}, unavailable(), exclude: [:slow])

      assert [_notice] = decision.notices
    end
  end

  describe "TEMPORAL_REQUIRE_INTEGRATION=1" do
    test "raises instead of skipping when the server is unavailable" do
      assert_raise RuntimeError, ~r/TEMPORAL_REQUIRE_INTEGRATION=1/, fn ->
        IntegrationGate.decide(%{"TEMPORAL_REQUIRE_INTEGRATION" => "1"}, unavailable())
      end
    end

    test "passes through when the server is available" do
      decision = IntegrationGate.decide(%{"TEMPORAL_REQUIRE_INTEGRATION" => "1"}, available())

      refute :integration in decision.exclude
    end

    test "raises when integration is also explicitly disabled" do
      assert_raise RuntimeError, ~r/TEMPORAL_REQUIRE_INTEGRATION=1/, fn ->
        IntegrationGate.decide(
          %{"TEMPORAL_REQUIRE_INTEGRATION" => "1", "TEMPORAL_INTEGRATION" => "0"},
          available()
        )
      end
    end
  end
end
