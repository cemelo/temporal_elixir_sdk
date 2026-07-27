# Makes the following `mix test` in the same run treat an unavailable ephemeral Temporal server as
# a hard failure instead of a reported skip.
#
# Used by `mix test.ci`. Without it, a CI job that lost network access would go green having run no
# end-to-end tests at all, and the skip would quietly become the permanent state.
#
# This runs in the same BEAM process as the `test` task that follows it in the alias, so setting
# the variable here reaches `Temporal.Testing.IntegrationGate`.
System.put_env("TEMPORAL_REQUIRE_INTEGRATION", "1")
