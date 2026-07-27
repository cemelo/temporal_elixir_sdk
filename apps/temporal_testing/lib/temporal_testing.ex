defmodule Temporal.Testing do
  @moduledoc """
  Testing package corresponding to `@temporalio/testing`.

  Use `Temporal.Testing.MockActivityEnvironment` for serverless Activity unit tests,
  `Temporal.Testing.TestWorkflowEnvironment` for server-backed Workflow tests, and
  `Temporal.Testing.Replayer` to check recorded histories against Workflow code.
  """

  alias Temporal.Failure.ApplicationError
  alias Temporal.Testing.AssertionInterceptor

  @doc """
  Whether a failure came from an assertion inside Workflow or Activity code.

  Lets a test assert that execution failed *because of* the assertion it expected, rather than for
  some unrelated reason that happens to also fail.

      assert {:error, error} = run_workflow()
      assert Temporal.Testing.assertion_error?(error)
  """
  @spec assertion_error?(term()) :: boolean()
  def assertion_error?(%ApplicationError{type: type}),
    do: type == AssertionInterceptor.type_name()

  def assertion_error?(_other), do: false
end
