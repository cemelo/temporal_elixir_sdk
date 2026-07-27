if Code.ensure_loaded?(Plug) do
  defmodule Temporal.Telemetry.Prometheus.Plug do
    @moduledoc """
    Serves the Prometheus exposition text for the standard Temporal metric set.

    Mount it wherever `/metrics` belongs in an endpoint you already run:

        forward "/metrics", to: Temporal.Telemetry.Prometheus.Plug

        # or, for a reporter started under a non-default name
        forward "/metrics", to: Temporal.Telemetry.Prometheus.Plug, init_opts: [name: :my_metrics]

    Compiled only when `:plug` is available, so `:temporal_telemetry_prometheus` stays usable
    without a web stack.
    """

    @behaviour Plug

    import Plug.Conn

    @impl true
    def init(options),
      do: Keyword.get(options, :name, Temporal.Telemetry.Prometheus.default_name())

    @impl true
    def call(conn, name) do
      conn
      |> put_resp_content_type("text/plain")
      |> send_resp(200, Temporal.Telemetry.Prometheus.scrape(name))
      |> halt()
    end
  end
end
