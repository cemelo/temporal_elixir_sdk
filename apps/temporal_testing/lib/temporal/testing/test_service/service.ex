defmodule Temporal.Testing.TestService.Service do
  use GRPC.Service, name: "temporal.api.testservice.v1.TestService"

  alias Temporal.Testing.TestService, as: TS

  rpc(:LockTimeSkipping, TS.LockTimeSkippingRequest, TS.LockTimeSkippingResponse)
  rpc(:UnlockTimeSkipping, TS.UnlockTimeSkippingRequest, TS.UnlockTimeSkippingResponse)
  rpc(:Sleep, TS.SleepRequest, TS.SleepResponse)
  rpc(:SleepUntil, TS.SleepUntilRequest, TS.SleepResponse)
  rpc(:UnlockTimeSkippingWithSleep, TS.SleepRequest, TS.SleepResponse)
  rpc(:GetCurrentTime, Google.Protobuf.Empty, TS.GetCurrentTimeResponse)
end

defmodule Temporal.Testing.TestService.Stub do
  use GRPC.Stub, service: Temporal.Testing.TestService.Service
end
