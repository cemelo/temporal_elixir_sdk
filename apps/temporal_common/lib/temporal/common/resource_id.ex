defmodule Temporal.Common.ResourceId do
  @moduledoc """
  The `resource_id` a request carries so proxies can route it without decoding task tokens.

  Task completions, failures and heartbeats name the execution they belong to as
  `workflow:<workflow_id>`, or `activity:<activity_id>` for a standalone Activity, which has no
  Workflow. The format matches the other Temporal SDKs.
  """

  @doc "The resource id of a Workflow Execution."
  @spec workflow(String.t() | nil) :: String.t()
  def workflow(workflow_id) when is_binary(workflow_id) and workflow_id != "",
    do: "workflow:" <> workflow_id

  def workflow(_none), do: ""

  @doc "The resource id of a standalone Activity Execution."
  @spec activity(String.t() | nil) :: String.t()
  def activity(activity_id) when is_binary(activity_id) and activity_id != "",
    do: "activity:" <> activity_id

  def activity(_none), do: ""

  @doc """
  The resource id for an Activity: its Workflow when it has one, itself when it is standalone,
  and empty when neither id is known.
  """
  @spec for_activity(String.t() | nil, String.t() | nil) :: String.t()
  def for_activity(workflow_id, activity_id) do
    case workflow(workflow_id) do
      "" -> activity(activity_id)
      resource_id -> resource_id
    end
  end

  @doc "The resource id of an Activity Task, read off the polled task."
  @spec for_activity_task(map()) :: String.t()
  def for_activity_task(task) do
    workflow_id =
      case Map.get(task, :workflow_execution) do
        %{workflow_id: workflow_id} -> workflow_id
        _none -> nil
      end

    for_activity(workflow_id, Map.get(task, :activity_id))
  end
end
