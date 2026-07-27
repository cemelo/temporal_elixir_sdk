defmodule Temporal.Cloud.ChannelOptionsTest do
  use ExUnit.Case, async: true

  alias Temporal.Cloud.Client

  defp http2(options), do: Client.channel_options(options)[:adapter_opts][:http2_opts]

  test "keepalive defaults are set rather than left to the gRPC library" do
    assert %{keepalive: 30_000} = http2([])
  end

  test "keepalive is overridable" do
    assert %{keepalive: 5_000} = http2(keepalive: 5_000)
  end

  test "keepalive_tolerance passes through when set" do
    assert %{keepalive_tolerance: 3} = http2(keepalive_tolerance: 3)
    refute Map.has_key?(http2([]), :keepalive_tolerance)
  end

  test "the derived options are ones gun will actually accept" do
    for options <- [[], [keepalive: 5_000], [keepalive: false], [keepalive_tolerance: 3]] do
      assert :ok = :gun_http2.check_options(http2(options)),
             "gun rejected the options derived from #{inspect(options)}"
    end
  end

  test "options gun rejects are refused up front rather than at connect time" do
    for option <- [:keepalive_timeout, :http2_max_pings_without_data] do
      assert_raise ArgumentError, ~r/not a supported option/, fn ->
        http2([{option, 1_000}])
      end
    end
  end

  test "message limits are not passed at connect, which the gRPC library rejects" do
    options = Client.channel_options(max_receive_message_length: 100, max_send_message_length: 50)

    refute Keyword.has_key?(options, :max_receive_message_length)
    refute Keyword.has_key?(options, :max_send_message_length)
  end

  test "channel_args pass through as an escape hatch" do
    options = Client.channel_options(channel_args: [custom_thing: true])

    assert options[:adapter_opts][:custom_thing] == true
    assert options[:adapter_opts][:http2_opts].keepalive == 30_000
  end
end
