ExUnit.start()

Temporal.Testing.IntegrationGate.configure()

ExUnit.after_suite(fn _results -> Temporal.Testing.TestWorkflowEnvironment.stop_all() end)
