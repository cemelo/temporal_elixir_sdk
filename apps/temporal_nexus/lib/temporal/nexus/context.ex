defmodule Temporal.Nexus.Context do
  @moduledoc """
  Metadata supplied to a Nexus operation handler.

  ## Response links

  `links` carries the *inbound* links the caller sent — normally one pointing at the
  `NexusOperationScheduled` event in the caller's history. Attaching them to whatever the handler
  starts is what lets the UI navigate caller → callee.

  The reverse direction needs an *outbound* link, returned on the `StartOperationResponse` so the
  caller's `NexusOperation` history event points back at the Workflow that served it. A handler
  contributes one with `put_outbound_link/1`; the Nexus task executor drains them onto the
  response. Without it the two histories are navigable in one direction only.

  Outbound links are process-scoped rather than a field on this struct because the struct reaches
  the handler by value. A handler that added a link to its own copy would have nowhere to return
  it: `c:Temporal.Nexus.execute/3` answers with the operation's *result*, and threading a second
  value through every handler signature — including the ones that only ever return `{:ok, value}` —
  would push the whole linking mechanism into user code.
  """

  alias Temporal.Api.Nexus.V1.Link, as: NexusLink
  alias Temporal.Api.Common.V1.Link, as: TemporalLink

  @outbound_links_key {__MODULE__, :outbound_links}

  defstruct [
    :namespace,
    :task_queue,
    :endpoint,
    :service,
    :operation,
    :request_id,
    :headers,
    :callback,
    :callback_headers,
    :links,
    :scheduled_time,
    :capabilities,
    :deadline,
    :client
  ]

  @type t :: %__MODULE__{}

  @doc """
  Adds a link to the `StartOperationResponse` this handler is about to answer with.

  Accepts either link representation — see `Temporal.Nexus.Link` for why there are two — and
  ignores anything with no Nexus representation, because a link is navigational metadata and must
  never fail the operation carrying it.
  """
  @spec put_outbound_link(NexusLink.t() | TemporalLink.t() | nil) :: :ok
  def put_outbound_link(%NexusLink{} = link) do
    Process.put(@outbound_links_key, outbound_links() ++ [link])
    :ok
  end

  def put_outbound_link(%TemporalLink{} = link),
    do: put_outbound_link(Temporal.Nexus.Link.from_temporal_link(link))

  def put_outbound_link(_link), do: :ok

  @doc "The links contributed so far by the handler running in this process."
  @spec outbound_links() :: [NexusLink.t()]
  def outbound_links, do: Process.get(@outbound_links_key, [])

  @doc """
  Runs `fun` with a fresh outbound-link accumulator, returning its result and the links it added.

  Scoped rather than drained afterwards because a Nexus task that fails never reaches the response,
  and a Worker process serves many tasks: links left behind by a failed handler would surface on
  the next operation's response, pointing the caller at an unrelated Workflow.
  """
  @spec collect_outbound_links((-> result)) :: {result, [NexusLink.t()]} when result: term()
  def collect_outbound_links(fun) when is_function(fun, 0) do
    previous = Process.get(@outbound_links_key)
    Process.put(@outbound_links_key, [])

    try do
      result = fun.()
      {result, outbound_links()}
    after
      if previous,
        do: Process.put(@outbound_links_key, previous),
        else: Process.delete(@outbound_links_key)
    end
  end
end
