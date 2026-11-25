defmodule Temporal.Common.PayloadVisitorTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Command.V1, as: Command
  alias Temporal.Api.Common.V1.{Header, Payload, Payloads, SearchAttributes}
  alias Temporal.Api.Update.V1.Outcome
  alias Temporal.Common.PayloadVisitor

  defp payload(tag), do: %Payload{metadata: %{"encoding" => "binary/plain"}, data: tag}
  defp mark(%Payload{} = payload), do: %{payload | data: "seen:" <> payload.data}

  test "visits payloads nested in commands, oneofs, repeated fields and maps" do
    command = %Command.Command{
      command_type: :COMMAND_TYPE_SCHEDULE_ACTIVITY_TASK,
      attributes:
        {:schedule_activity_task_command_attributes,
         %Command.ScheduleActivityTaskCommandAttributes{
           activity_id: "a-1",
           input: %Payloads{payloads: [payload("one"), payload("two")]}
         }}
    }

    marker = %Command.Command{
      command_type: :COMMAND_TYPE_RECORD_MARKER,
      attributes:
        {:record_marker_command_attributes,
         %Command.RecordMarkerCommandAttributes{
           marker_name: "m",
           details: %{"result" => %Payloads{payloads: [payload("three")]}}
         }}
    }

    message = %{commands: [command, marker], other: :untouched}

    assert PayloadVisitor.reduce(message, [], &[&1.data | &2]) |> Enum.sort() ==
             ["one", "three", "two"]

    mapped = PayloadVisitor.map(message, &mark/1)

    assert mapped.other == :untouched
    [%{attributes: {_tag, activity}}, %{attributes: {_marker_tag, recorded}}] = mapped.commands
    assert Enum.map(activity.input.payloads, & &1.data) == ["seen:one", "seen:two"]
    assert activity.activity_id == "a-1"
    assert [%{data: "seen:three"}] = recorded.details["result"].payloads
  end

  test "leaves search attributes and headers alone" do
    message = %{
      search: %SearchAttributes{indexed_fields: %{"k" => payload("indexed")}},
      header: %Header{fields: %{"trace" => payload("header")}},
      input: payload("input")
    }

    mapped = PayloadVisitor.map(message, &mark/1)

    assert mapped.search == message.search
    assert mapped.header == message.header
    assert mapped.input.data == "seen:input"
  end

  test "reaches payloads inside a temporal.api Any body and re-encodes it" do
    outcome = %Outcome{value: {:success, %Payloads{payloads: [payload("result")]}}}

    any = %Google.Protobuf.Any{
      type_url: "type.googleapis.com/temporal.api.update.v1.Outcome",
      value: Outcome.encode(outcome)
    }

    mapped = PayloadVisitor.map(%{body: any}, &mark/1)

    assert %Outcome{value: {:success, %Payloads{payloads: [%{data: "seen:result"}]}}} =
             Outcome.decode(mapped.body.value)

    opaque = %Google.Protobuf.Any{type_url: "type.googleapis.com/unknown.Thing", value: "bytes"}
    assert PayloadVisitor.map(%{body: opaque}, &mark/1) == %{body: opaque}
  end

  test "map_reduce visits in the same order as reduce, so a batch can be zipped back" do
    message = %{
      b: [payload("2"), payload("3")],
      a: payload("1"),
      c: %{z: payload("5"), y: payload("4")}
    }

    collected = message |> PayloadVisitor.reduce([], &[&1 | &2]) |> Enum.reverse()
    replacements = Enum.map(collected, &mark/1)

    {mapped, []} =
      PayloadVisitor.map_reduce(message, replacements, fn _payload, [next | rest] ->
        {next, rest}
      end)

    assert mapped == PayloadVisitor.map(message, &mark/1)
  end
end
