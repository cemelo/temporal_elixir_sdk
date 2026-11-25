defmodule Temporal.Workflow.Codec do
  @moduledoc """
  Payload conversion inside the Workflow Runtime.

  ## Serialization context is the payload's *writer*

  A serialization context identifies who wrote a payload, not who is reading it. That is why
  Activity arguments (written by the Workflow that scheduled the Activity) and Activity results
  (written by the Activity worker) legitimately carry different contexts — and why both sides have
  to name the *same writer* for a codec that keys on identity to work.

  The Workflow-level codec identifies the Workflow. The `for_*` constructors derive from it the
  context of whatever the Workflow is addressing, so a command's payloads are keyed by the thing
  they belong to rather than by the Workflow that happened to emit them.

  A codec must select its key from a documented subset of the context and tolerate other fields
  being populated: the client writes signal arguments knowing only the Workflow id and run id,
  while the Workflow reads them knowing its type and task queue too. Those are the same identity
  described in more detail, not different ones.
  """

  alias Temporal.Common.{DataConverter, ExternalStorage, PayloadCodec, SerializationContext}
  alias Temporal.Api.Common.V1.{Payload, Payloads}

  defstruct data_converter: Temporal.Common.DataConverter.ErlangTerm,
            payload_codecs: [],
            encode_common_attributes: false,
            codec_headers: false,
            external_storage: nil,
            serialization_context: %SerializationContext{}

  @type t :: %__MODULE__{}

  def from_options(options) do
    %__MODULE__{
      data_converter: resolve_converter(Keyword.get(options, :data_converter)),
      payload_codecs: Keyword.get(options, :payload_codecs, []),
      encode_common_attributes: Keyword.get(options, :encode_common_attributes, false),
      codec_headers: Keyword.get(options, :codec_headers, false) == true,
      external_storage: Keyword.get(options, :external_storage),
      serialization_context:
        SerializationContext.new(
          namespace: Keyword.get(options, :namespace),
          workflow_id: Keyword.get(options, :workflow_id),
          workflow_type: Keyword.get(options, :workflow_type),
          run_id: Keyword.get(options, :run_id),
          task_queue: Keyword.get(options, :task_queue)
        )
    }
  end

  defp resolve_converter(nil), do: Temporal.Common.DataConverter.ErlangTerm
  defp resolve_converter(converter), do: DataConverter.resolve(converter)

  # Encoding deliberately does not store payloads externally, although decoding retrieves them.
  # Workflow code re-runs on every replay and re-encodes every command it emitted before; storing
  # here would upload the same payloads again each time. The Worker stores the payloads of the
  # commands it actually sends instead, once, when it completes the Workflow Task.
  def encode(codec, values) do
    payloads = DataConverter.encode(codec.data_converter, values).payloads

    {:ok, payloads} =
      PayloadCodec.encode(codec.payload_codecs, payloads, codec.serialization_context)

    %Payloads{payloads: payloads}
  end

  def encode_one(codec, value) do
    %Payloads{payloads: [payload]} = encode(codec, [value])
    payload
  end

  @doc """
  Derives a codec whose serialization context layers `fields` over this one.

  Used to *refine* identity — adding the Activity a payload belongs to, for instance — while
  keeping everything the Workflow-level context already established.
  """
  @spec scoped(t(), keyword() | map()) :: t()
  def scoped(%__MODULE__{serialization_context: base} = codec, fields),
    do: %{codec | serialization_context: SerializationContext.merge(base, fields)}

  @doc """
  The codec for payloads written by, or on behalf of, an Activity this Workflow scheduled.

  Must produce the same context as the one `Temporal.Activity.Executor` and
  `Temporal.Worker.Executor.Activity` build for the same Activity. When they disagree, a codec that
  selects a key from the Activity's identity encrypts under one key and decrypts under another.
  """
  @spec for_activity(t(), String.t(), String.t() | nil, String.t() | nil) :: t()
  def for_activity(codec, activity_id, activity_type, task_queue),
    do:
      scoped(codec,
        activity_id: activity_id,
        activity_type: activity_type,
        task_queue: task_queue
      )

  @doc """
  The codec for payloads addressed to a Child Workflow.

  Built fresh rather than merged: a child is a *different execution*, so the parent's workflow id,
  type, and run id must not leak into a context that claims to identify the child.
  """
  @spec for_child(t(), keyword()) :: t()
  def for_child(%__MODULE__{serialization_context: base} = codec, fields) do
    fields =
      fields |> Keyword.put_new(:namespace, base.namespace) |> Enum.reject(&is_nil(elem(&1, 1)))

    %{codec | serialization_context: SerializationContext.new(fields)}
  end

  @doc "The codec for payloads addressed to an unrelated Workflow, such as an external signal."
  @spec for_external(t(), String.t(), String.t() | nil) :: t()
  def for_external(codec, workflow_id, run_id),
    do: for_child(codec, workflow_id: workflow_id, run_id: run_id)

  @doc "The codec for payloads belonging to a Nexus operation this Workflow started."
  @spec for_nexus(t(), String.t(), String.t(), String.t()) :: t()
  def for_nexus(codec, endpoint, service, operation),
    do:
      scoped(codec,
        nexus_endpoint: endpoint,
        nexus_service: service,
        nexus_operation: operation
      )

  @doc """
  The codec for this Workflow's own result and failure, or an Update's.

  Normally the Workflow's codec. When a Nexus operation handler started the Workflow or sent the
  Update, the outcome is written under the operation's identity instead, because the Nexus caller
  is who reads it; see `Temporal.Common.SerializationContext.from_propagated_nexus/2`.
  """
  @spec for_outcome(t(), nil | map()) :: t()
  def for_outcome(%__MODULE__{serialization_context: base} = codec, propagated) do
    case SerializationContext.from_propagated_nexus(base.namespace, propagated) do
      nil -> codec
      context -> %{codec | serialization_context: context}
    end
  end

  def decode(_codec, nil), do: []

  def decode(codec, %Payloads{payloads: payloads}) do
    payloads = ExternalStorage.retrieve(codec.external_storage, payloads)

    {:ok, payloads} =
      PayloadCodec.decode(codec.payload_codecs, payloads, codec.serialization_context)

    DataConverter.decode(codec.data_converter, %Payloads{payloads: payloads})
  end

  def decode_one(codec, %Payload{} = payload) do
    [value] = decode(codec, %Payloads{payloads: [payload]})
    value
  end
end
