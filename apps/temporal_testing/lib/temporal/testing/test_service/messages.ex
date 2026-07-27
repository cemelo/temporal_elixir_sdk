defmodule Temporal.Testing.TestService.LockTimeSkippingRequest do
  use Protobuf, full_name: "temporal.api.testservice.v1.LockTimeSkippingRequest", syntax: :proto3
end

defmodule Temporal.Testing.TestService.LockTimeSkippingResponse do
  use Protobuf, full_name: "temporal.api.testservice.v1.LockTimeSkippingResponse", syntax: :proto3
end

defmodule Temporal.Testing.TestService.UnlockTimeSkippingRequest do
  use Protobuf,
    full_name: "temporal.api.testservice.v1.UnlockTimeSkippingRequest",
    syntax: :proto3
end

defmodule Temporal.Testing.TestService.UnlockTimeSkippingResponse do
  use Protobuf,
    full_name: "temporal.api.testservice.v1.UnlockTimeSkippingResponse",
    syntax: :proto3
end

defmodule Temporal.Testing.TestService.SleepRequest do
  use Protobuf, full_name: "temporal.api.testservice.v1.SleepRequest", syntax: :proto3
  field :duration, 1, type: Google.Protobuf.Duration
end

defmodule Temporal.Testing.TestService.SleepUntilRequest do
  use Protobuf, full_name: "temporal.api.testservice.v1.SleepUntilRequest", syntax: :proto3
  field :timestamp, 1, type: Google.Protobuf.Timestamp
end

defmodule Temporal.Testing.TestService.SleepResponse do
  use Protobuf, full_name: "temporal.api.testservice.v1.SleepResponse", syntax: :proto3
end

defmodule Temporal.Testing.TestService.GetCurrentTimeResponse do
  use Protobuf, full_name: "temporal.api.testservice.v1.GetCurrentTimeResponse", syntax: :proto3
  field :time, 1, type: Google.Protobuf.Timestamp
end
