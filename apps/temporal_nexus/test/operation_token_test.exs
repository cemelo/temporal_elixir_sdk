defmodule Temporal.Nexus.OperationTokenTest do
  use ExUnit.Case, async: true

  alias Temporal.Nexus.OperationToken

  # Emitted by the TypeScript SDK at bf38692:
  #
  #   generateWorkflowRunOperationToken("my-namespace", "wf-123")
  #   # packages/nexus/src/token.ts:61
  #
  # which is base64url(JSON.stringify({t: 1, ns: "my-namespace", wid: "wf-123"})).
  # Pinned here rather than round-tripped against ourselves: a token that only this SDK can read is
  # exactly the bug this replaced, and a self-round-trip cannot detect it.
  @typescript_token "eyJ0IjoxLCJucyI6Im15LW5hbWVzcGFjZSIsIndpZCI6IndmLTEyMyJ9"
  @typescript_json ~s({"t":1,"ns":"my-namespace","wid":"wf-123"})

  describe "cross-SDK wire format" do
    test "decodes a token emitted by the TypeScript SDK" do
      assert {:ok, token} = OperationToken.decode(@typescript_token)
      assert token.namespace == "my-namespace"
      assert token.workflow_id == "wf-123"
      assert token.type == :workflow_run
      assert token.version == 0
    end

    test "emits byte-identical output to the TypeScript SDK" do
      encoded = OperationToken.encode(OperationToken.workflow_run("my-namespace", "wf-123"))

      assert encoded == @typescript_token
      assert Base.url_decode64!(encoded, padding: false) == @typescript_json
    end

    test "never emits a version field" do
      json =
        OperationToken.workflow_run("ns", "wf")
        |> OperationToken.encode()
        |> Base.url_decode64!(padding: false)

      refute json =~ ~s("v")
      assert {:ok, decoded} = Jason.decode(json)
      refute Map.has_key?(decoded, "v")
    end

    test "accepts an explicit v of 0, which means the current format" do
      encoded =
        %{"v" => 0, "t" => 1, "ns" => "ns", "wid" => "wf"}
        |> Jason.encode!()
        |> Base.url_encode64(padding: false)

      assert {:ok, token} = OperationToken.decode(encoded)
      assert token.workflow_id == "wf"
    end
  end

  describe "round-trip" do
    test "round-trips a Workflow-run token" do
      token = OperationToken.workflow_run("ns-1", "wf-1")

      assert {:ok, decoded} = token |> OperationToken.encode() |> OperationToken.decode()
      assert decoded.namespace == "ns-1"
      assert decoded.workflow_id == "wf-1"
      assert decoded.type == :workflow_run
      assert decoded.version == OperationToken.version()
    end

    test "the wire form is base64url without padding, so it is URL-safe" do
      encoded = OperationToken.encode(OperationToken.workflow_run("ns", "wf"))

      refute encoded =~ "="
      refute encoded =~ "+"
      refute encoded =~ "/"
    end

    test "carries no run id, so it survives continue-as-new" do
      token = OperationToken.workflow_run("ns", "wf")
      json = token |> OperationToken.encode() |> Base.url_decode64!(padding: false)

      refute json =~ "run"
    end
  end

  describe "rejection" do
    test "a future version is refused rather than guessed" do
      encoded =
        %{"v" => 99, "t" => 1, "ns" => "ns", "wid" => "wf"}
        |> Jason.encode!()
        |> Base.url_encode64(padding: false)

      assert {:error, {:unsupported_token_version, 99}} = OperationToken.decode(encoded)
    end

    test "an unknown operation type is refused" do
      encoded =
        %{"t" => 42, "ns" => "ns", "wid" => "wf"}
        |> Jason.encode!()
        |> Base.url_encode64(padding: false)

      assert {:error, :invalid_token} = OperationToken.decode(encoded)
    end

    test "a missing or non-string namespace is refused" do
      for attrs <- [%{"t" => 1, "wid" => "wf"}, %{"t" => 1, "ns" => 5, "wid" => "wf"}] do
        encoded = attrs |> Jason.encode!() |> Base.url_encode64(padding: false)
        assert {:error, :invalid_token} = OperationToken.decode(encoded)
      end
    end

    test "a Workflow-run token without a Workflow id is refused" do
      for attrs <- [%{"t" => 1, "ns" => "ns"}, %{"t" => 1, "ns" => "ns", "wid" => ""}] do
        encoded = attrs |> Jason.encode!() |> Base.url_encode64(padding: false)
        assert {:error, :invalid_token} = OperationToken.decode(encoded)
      end
    end

    test "malformed input is refused without raising" do
      assert {:error, :invalid_token} = OperationToken.decode("not-base64!!")

      assert {:error, :invalid_token} =
               OperationToken.decode(Base.url_encode64("not json", padding: false))

      assert {:error, :invalid_token} =
               OperationToken.decode(Base.url_encode64("[1,2,3]", padding: false))

      assert {:error, :invalid_token} = OperationToken.decode("")
      assert {:error, :invalid_token} = OperationToken.decode(nil)
      assert {:error, :invalid_token} = OperationToken.decode(123)
    end
  end
end
