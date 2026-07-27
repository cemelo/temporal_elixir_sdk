defmodule Temporal.Common.SearchAttributesTest do
  use ExUnit.Case, async: true

  alias Temporal.Api.Common.V1.SearchAttributes, as: Proto
  alias Temporal.Common.SearchAttributes

  describe "deletion" do
    test "a nil value carries no type metadata, and is json/plain null" do
      for values <- [
            %{SearchAttributes.key("Tier", :keyword) => nil},
            %{"Tier" => nil}
          ] do
        assert %Proto{indexed_fields: %{"Tier" => payload}} = SearchAttributes.to_proto(values)
        refute Map.has_key?(payload.metadata, "type")
        assert payload.metadata["encoding"] == "json/plain"
        assert payload.data == "null"
      end
    end

    test "both wire shapes of a deletion read back as nil" do
      for payload <- [
            %Temporal.Api.Common.V1.Payload{metadata: %{"encoding" => "binary/null"}, data: <<>>},
            %Temporal.Api.Common.V1.Payload{metadata: %{"encoding" => "json/plain"}, data: "null"}
          ] do
        proto = %Proto{indexed_fields: %{"Tier" => payload}}

        assert SearchAttributes.from_proto(proto) == %{"Tier" => nil}
      end
    end

    test "a nil value on a datetime key does not raise" do
      assert %Proto{} = SearchAttributes.to_proto(%{SearchAttributes.key("At", :datetime) => nil})
    end

    test "a deletion reads back as nil" do
      assert %{"Tier" => nil} =
               %{"Tier" => nil} |> SearchAttributes.to_proto() |> SearchAttributes.from_proto()
    end
  end

  describe "typed round-trip" do
    test "every value type survives" do
      at = DateTime.from_naive!(~N[2026-07-25 12:00:00], "Etc/UTC")

      values = %{
        SearchAttributes.key("Name", :text) => "acme",
        SearchAttributes.key("Tier", :keyword) => "gold",
        SearchAttributes.key("Count", :integer) => 42,
        SearchAttributes.key("Ratio", :float) => 1.5,
        SearchAttributes.key("Active", :boolean) => true,
        SearchAttributes.key("At", :datetime) => at,
        SearchAttributes.key("Tags", :keyword_list) => ["a", "b"]
      }

      decoded = values |> SearchAttributes.to_proto() |> SearchAttributes.from_proto()

      assert decoded["Name"] == "acme"
      assert decoded["Tier"] == "gold"
      assert decoded["Count"] == 42
      assert decoded["Ratio"] == 1.5
      assert decoded["Active"] == true
      assert decoded["Tags"] == ["a", "b"]
      assert DateTime.compare(decoded["At"], at) == :eq
    end

    test "a single-element keyword list comes back as a list" do
      proto = SearchAttributes.to_proto(%{SearchAttributes.key("Tags", :keyword_list) => "solo"})

      assert SearchAttributes.from_proto(proto) == %{"Tags" => ["solo"]}
    end

    test "an unrecognised type decodes to whatever JSON produced, rather than raising" do
      proto = %Proto{
        indexed_fields: %{
          "X" => %Temporal.Api.Common.V1.Payload{
            metadata: %{"encoding" => "json/plain", "type" => "TypeFromANewerServer"},
            data: "123"
          }
        }
      }

      assert SearchAttributes.from_proto(proto) == %{"X" => 123}
    end
  end

  describe "encoding contract" do
    test "always JSON, never the codec" do
      assert %Proto{indexed_fields: %{"Tier" => payload}} =
               SearchAttributes.to_proto(%{"Tier" => "gold"})

      assert payload.metadata["encoding"] == "json/plain"
    end
  end

  describe "untyped values" do
    test "are array-wrapped, which is the only shape the untyped converters accept" do
      assert %Proto{indexed_fields: %{"Tier" => payload}} =
               SearchAttributes.to_proto(%{"Tier" => "gold"})

      assert payload.data == ~s(["gold"])
      refute Map.has_key?(payload.metadata, "type")
    end

    test "an already-wrapped value is not wrapped twice" do
      assert %Proto{indexed_fields: %{"Tags" => payload}} =
               SearchAttributes.to_proto(%{"Tags" => ["a", "b"]})

      assert payload.data == ~s(["a","b"])
    end

    test "a typed value is not wrapped -- the type metadata is what carries the shape" do
      assert %Proto{indexed_fields: %{"Tier" => payload}} =
               SearchAttributes.to_proto(%{SearchAttributes.key("Tier", :keyword) => "gold"})

      assert payload.data == ~s("gold")
    end

    test "decode accepts both the wrapped and the bare form" do
      for data <- [~s(["gold"]), ~s("gold")] do
        proto = %Proto{
          indexed_fields: %{
            "Tier" => %Temporal.Api.Common.V1.Payload{
              metadata: %{"encoding" => "json/plain"},
              data: data
            }
          }
        }

        assert SearchAttributes.from_proto(proto) == %{"Tier" => "gold"}
      end
    end

    test "a scalar round-trips as the scalar it was passed in as" do
      values = %{"Tier" => "gold", "Count" => 42, "Active" => true}

      assert values |> SearchAttributes.to_proto() |> SearchAttributes.from_proto() == values
    end

    test "a multi-value untyped attribute stays a list" do
      assert %{"Tags" => ["a", "b"]} =
               %{"Tags" => ["a", "b"]}
               |> SearchAttributes.to_proto()
               |> SearchAttributes.from_proto()
    end
  end

  describe "passthrough" do
    test "an already-built proto is returned untouched" do
      proto = SearchAttributes.to_proto(%{"Tier" => "gold"})

      assert SearchAttributes.to_proto(proto) == proto
    end

    test "nil in, nil out" do
      assert SearchAttributes.to_proto(nil) == nil
      assert SearchAttributes.from_proto(nil) == %{}
    end
  end
end
