defmodule Temporal.Common.ExternalStorage.NotConfiguredError do
  @moduledoc "A reference to an externally stored payload was read with no storage configured."
  defexception message:
                 "[TMPRL1105] Detected externally stored payload(s) but external storage is " <>
                   "not configured."
end

defmodule Temporal.Common.ExternalStorage.UnregisteredDriverError do
  @moduledoc "A reference, or the driver selector, named a driver that is not registered."
  defexception [:driver_name, :message]

  @impl true
  def exception(fields) do
    name = Keyword.get(fields, :driver_name)

    %__MODULE__{
      driver_name: name,
      message: Keyword.get(fields, :message, "no driver registered with name #{inspect(name)}")
    }
  end
end

defmodule Temporal.Common.ExternalStorage.DriverError do
  @moduledoc "A storage driver failed to store or retrieve payloads. `:reason` holds its error."
  defexception [:driver_name, :operation, :reason, :message]

  @impl true
  def exception(fields) do
    name = Keyword.get(fields, :driver_name)
    operation = Keyword.get(fields, :operation)
    reason = Keyword.get(fields, :reason)

    %__MODULE__{
      driver_name: name,
      operation: operation,
      reason: reason,
      message:
        "storage driver #{inspect(name)} failed to #{operation} payloads: #{describe(reason)}"
    }
  end

  defp describe(%{__exception__: true} = error), do: Exception.message(error)
  defp describe(reason), do: inspect(reason)
end

defmodule Temporal.Common.ExternalStorage.ReferenceError do
  @moduledoc "A reference payload was malformed, or a driver's answer did not match its request."
  defexception message: "invalid external storage reference"
end
