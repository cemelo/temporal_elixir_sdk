defmodule Temporal.Client.Options do
  @moduledoc false

  def put_if(map, _key, nil), do: map
  def put_if(map, _key, false), do: map
  def put_if(map, key, value), do: Map.put(map, key, value)

  def workflow_type(module) when is_atom(module) do
    if function_exported?(module, :__temporal_workflow_type__, 0) do
      module.__temporal_workflow_type__()
    else
      inspect(module)
    end
  end

  def workflow_type(name), do: to_string(name)

  def activity_type(module) when is_atom(module) do
    if function_exported?(module, :__temporal_activity_type__, 0) do
      module.__temporal_activity_type__()
    else
      inspect(module)
    end
  end

  def activity_type(name), do: to_string(name)
end
