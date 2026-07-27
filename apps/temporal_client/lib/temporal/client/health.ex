defmodule Temporal.Client.Health.HealthCheckRequest do
  @moduledoc false

  use Protobuf, full_name: "grpc.health.v1.HealthCheckRequest", syntax: :proto3

  field :service, 1, type: :string
end

defmodule Temporal.Client.Health.HealthCheckResponse.ServingStatus do
  @moduledoc false

  use Protobuf,
    enum: true,
    full_name: "grpc.health.v1.HealthCheckResponse.ServingStatus",
    syntax: :proto3

  field :UNKNOWN, 0
  field :SERVING, 1
  field :NOT_SERVING, 2
  field :SERVICE_UNKNOWN, 3
end

defmodule Temporal.Client.Health.HealthCheckResponse do
  @moduledoc false

  use Protobuf, full_name: "grpc.health.v1.HealthCheckResponse", syntax: :proto3

  field :status, 1, type: Temporal.Client.Health.HealthCheckResponse.ServingStatus, enum: true
end

defmodule Temporal.Client.Health.Service do
  @moduledoc false

  use GRPC.Service, name: "grpc.health.v1.Health"

  rpc(
    :Check,
    Temporal.Client.Health.HealthCheckRequest,
    Temporal.Client.Health.HealthCheckResponse
  )
end

defmodule Temporal.Client.Health.Stub do
  @moduledoc false

  use GRPC.Stub, service: Temporal.Client.Health.Service
end

defmodule Temporal.Client.Health do
  @moduledoc """
  The standard gRPC health service, as Temporal exposes it.

  Temporal serves `grpc.health.v1.Health` alongside its own services, and every other SDK exposes
  it — TypeScript hangs a `healthService` off its `Connection`. It is how a readiness probe asks
  whether the *server* is up, as opposed to whether a TCP connection happens to be open, and it is
  the only call that answers that without side effects.

  The service is not part of the `temporalio` protobuf package, so the two messages and the stub
  are declared here rather than generated. They are three fields in total and frozen by the gRPC
  health-checking spec.

      {:ok, :serving} = Temporal.Client.health(client)

  `:service` names a specific service to check; the default — the empty string — asks about the
  server as a whole, which is what a load balancer wants.
  """

  alias Temporal.Client.Connection
  alias Temporal.Client.Health.{HealthCheckRequest, Stub}

  @statuses %{
    UNKNOWN: :unknown,
    SERVING: :serving,
    NOT_SERVING: :not_serving,
    SERVICE_UNKNOWN: :service_unknown
  }

  @doc """
  Checks the server's serving status.

  Returns `{:ok, :serving}`, `{:ok, :not_serving}`, `{:ok, :unknown}`, or
  `{:ok, :service_unknown}`; a transport failure comes back as `{:error, reason}` mapped the same
  way every other client's errors are.
  """
  @spec check(Connection.t(), keyword()) :: {:ok, atom()} | {:error, term()}
  def check(%Connection{} = connection, options \\ []) do
    request = %HealthCheckRequest{service: Keyword.get(options, :service, "")}

    connection
    |> Temporal.Client.Service.rpc(Stub, :check, request, options)
    |> case do
      {:ok, response} -> {:ok, status(Map.get(response, :status))}
      other -> Temporal.Client.Error.map(other, kind: :health)
    end
  end

  @doc false
  @spec status(atom() | integer() | nil) :: atom()
  def status(nil), do: :unknown
  def status(status) when is_atom(status), do: Map.get(@statuses, status, :unknown)

  def status(status) when is_integer(status) do
    @statuses
    |> Enum.find(fn {name, _atom} ->
      Temporal.Client.Health.HealthCheckResponse.ServingStatus.value(name) == status
    end)
    |> case do
      {_name, atom} -> atom
      nil -> :unknown
    end
  end
end
