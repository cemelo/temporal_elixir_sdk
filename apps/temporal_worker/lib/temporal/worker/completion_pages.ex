defmodule Temporal.Worker.CompletionPages do
  @moduledoc """
  Sends a Workflow Task completion too large for one gRPC message as several.

  A Workflow Task that emits a very large number of commands can produce a completion over the
  roughly 4 MiB gRPC message limit, which the server cannot even receive. Where the Namespace
  advertises `workflow_task_completion_pagination`, the completion is split instead: the commands
  go out in order across intermediate pages, which the server buffers, and a final page carries
  everything else and tells the server to put them together.

  Only commands can be split. A completion with no commands, or with one command that is itself
  larger than a page, is sent whole and left to the server to judge.

  ## Delivery

  Intermediate pages are sent up to #{3} at a time and the final page only after all of them have
  been accepted, because it triggers the merge. If the server reports that it lost the buffered
  pages, the whole set is sent again from the first page, with backoff; that is a transient
  condition and the task token is still valid.
  """

  alias Temporal.Api.Workflowservice.V1.RespondWorkflowTaskCompletedRequest, as: Request
  alias Temporal.Failure.ApplicationError
  alias Temporal.Worker.{NamespaceInfo, RPC}

  # Below the gRPC limit, with headroom for what packing by command size leaves out: the request's
  # own fields and each command's framing.
  @max_page_bytes 4 * 1024 * 1024 - 512 * 1024
  @concurrency 3
  @resend_backoff_ms [100, 200, 400, 800, 1_600, 3_200, 5_000, 5_000]

  @doc "The largest page this module will build, in bytes."
  @spec max_page_bytes() :: pos_integer()
  def max_page_bytes, do: @max_page_bytes

  @doc """
  Splits `request` into pages no larger than `max_page_bytes`.

  Returns `{:single, request}` when it already fits or cannot be split, and
  `{:paginated, intermediate_pages, final_page}` otherwise. Intermediate pages carry only the
  task token, identity, namespace, resource id and their commands; the final page keeps every
  other field and is numbered with the count of pages before it.
  """
  @spec paginate(Request.t(), pos_integer()) ::
          {:single, Request.t()} | {:paginated, [Request.t()], Request.t()}
  def paginate(%Request{} = request, max_page_bytes \\ @max_page_bytes) do
    sizes = Enum.map(request.commands, &command_size/1)

    cond do
      byte_size(Request.encode(request)) <= max_page_bytes ->
        {:single, request}

      request.commands == [] or Enum.any?(sizes, &(&1 > max_page_bytes)) ->
        {:single, request}

      true ->
        template = %Request{
          task_token: request.task_token,
          identity: request.identity,
          namespace: request.namespace,
          resource_id: request.resource_id,
          intermediate_page: true
        }

        pages =
          request.commands
          |> Enum.zip(sizes)
          |> Enum.chunk_while(
            {[], 0},
            fn {command, size}, {current, total} ->
              if current != [] and total + size > max_page_bytes,
                do: {:cont, Enum.reverse(current), {[command], size}},
                else: {:cont, {[command | current], total + size}}
            end,
            fn
              {[], _total} -> {:cont, []}
              {current, _total} -> {:cont, Enum.reverse(current), []}
            end
          )
          |> Enum.with_index()
          |> Enum.map(fn {commands, index} ->
            %{template | commands: commands, page_number: index}
          end)

        final = %{request | commands: [], page_number: length(pages), intermediate_page: false}
        {:paginated, pages, final}
    end
  end

  @doc """
  Whether a completion's commands would exceed the Namespace's limit on a recombined completion.

  The server ends the Workflow when a paginated completion's buffered commands exceed that limit,
  so the Worker checks first and fails the task with a cause that says why. Applies only where
  pagination is on and a limit is advertised; returns `:ok` otherwise.
  """
  @spec check_size([struct()], NamespaceInfo.t() | nil) :: :ok | {:error, ApplicationError.t()}
  def check_size(commands, %NamespaceInfo{completion_size_limit: limit} = info)
      when is_integer(limit) do
    if enabled?(info) and Enum.sum(Enum.map(commands, &command_size/1)) > limit do
      {:error,
       %ApplicationError{
         message: "Workflow task completion exceeds the namespace size limit",
         type: "RequestTooLarge",
         non_retryable: true
       }}
    else
      :ok
    end
  end

  def check_size(_commands, _info), do: :ok

  @doc "Whether `reason` is the failure `check_size/2` returns."
  def request_too_large?({:error, reason}), do: request_too_large?(reason)
  def request_too_large?(%ApplicationError{type: "RequestTooLarge"}), do: true
  def request_too_large?(_reason), do: false

  @doc "Whether the Namespace lets a completion be paginated."
  @spec enabled?(NamespaceInfo.t() | nil) :: boolean()
  def enabled?(info), do: NamespaceInfo.capability?(info, :workflow_task_completion_pagination)

  @doc """
  Sends `request`, paginating it when the Namespace allows and its size requires.

  `send` is the function that delivers one request, returning `{:ok, response}` or
  `{:error, reason}`; it defaults to the Worker's response RPC.
  """
  @spec respond(Temporal.Client.Connection.t(), Request.t(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def respond(connection, %Request{} = request, options) do
    send = fn page -> RPC.respond(connection, :respond_workflow_task_completed, page, options) end
    info = Keyword.get_lazy(options, :namespace_info, fn -> lookup(Keyword.get(options, :id)) end)

    if enabled?(info) do
      case paginate(request, Keyword.get(options, :max_completion_page_bytes, @max_page_bytes)) do
        {:single, request} -> send.(request)
        {:paginated, pages, final} -> send_pages(pages, final, send, backoff(options))
      end
    else
      send.(request)
    end
  end

  defp lookup(nil), do: nil
  defp lookup(id), do: NamespaceInfo.get(id)

  defp backoff(options),
    do: Keyword.get(options, :completion_page_resend_backoff_ms, @resend_backoff_ms)

  defp send_pages(pages, final, send, backoff) do
    case send_once(pages, final, send) do
      {:error, reason} = error ->
        case {buffer_lost?(reason), backoff} do
          {true, [delay | rest]} ->
            Process.sleep(delay)
            send_pages(pages, final, send, rest)

          _give_up ->
            error
        end

      success ->
        success
    end
  end

  defp send_once(pages, final, send) do
    failure =
      pages
      |> Task.async_stream(send,
        max_concurrency: @concurrency,
        timeout: :infinity,
        ordered: false
      )
      |> Enum.find_value(fn
        {:ok, {:ok, _response}} -> nil
        {:ok, {:error, reason}} -> {:error, reason}
        {:exit, reason} -> {:error, reason}
      end)

    # The final page triggers the merge, so it goes only once every other page is buffered.
    failure || send.(final)
  end

  @doc false
  def buffer_lost?(%GRPC.RPCError{details: details}) do
    details
    |> List.wrap()
    |> Enum.any?(fn
      %Temporal.Api.Errordetails.V1.WorkflowTaskCompletionBufferLostFailure{} ->
        true

      %Google.Protobuf.Any{type_url: type_url} ->
        String.ends_with?(type_url, "WorkflowTaskCompletionBufferLostFailure")

      _other ->
        false
    end)
  end

  def buffer_lost?(%{cause: cause}) when not is_nil(cause), do: buffer_lost?(cause)
  def buffer_lost?(_reason), do: false

  defp command_size(%module{} = command), do: command |> module.encode() |> byte_size()
end
