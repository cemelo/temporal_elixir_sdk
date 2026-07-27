defmodule Temporal.Testing.TestServiceTest do
  use ExUnit.Case, async: true

  test "all time-skipping messages round-trip through protobuf encoding" do
    messages = [
      %Temporal.Testing.TestService.LockTimeSkippingRequest{},
      %Temporal.Testing.TestService.LockTimeSkippingResponse{},
      %Temporal.Testing.TestService.UnlockTimeSkippingRequest{},
      %Temporal.Testing.TestService.UnlockTimeSkippingResponse{},
      %Temporal.Testing.TestService.SleepUntilRequest{
        timestamp: %Google.Protobuf.Timestamp{seconds: 123, nanos: 456}
      },
      %Temporal.Testing.TestService.SleepResponse{},
      %Temporal.Testing.TestService.GetCurrentTimeResponse{
        time: %Google.Protobuf.Timestamp{seconds: 789}
      }
    ]

    for message <- messages do
      encoded = Protobuf.encode(message)
      assert message.__struct__.decode(encoded) == message
    end
  end

  test "time-skipping messages use the upstream protobuf names" do
    request = %Temporal.Testing.TestService.SleepRequest{
      duration: Temporal.Common.Duration.to_proto({5, :second})
    }

    encoded = Protobuf.encode(request)

    assert %Temporal.Testing.TestService.SleepRequest{duration: %{seconds: 5}} =
             Temporal.Testing.TestService.SleepRequest.decode(encoded)
  end
end
