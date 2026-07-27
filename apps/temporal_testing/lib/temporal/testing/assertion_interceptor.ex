defmodule Temporal.Testing.AssertionInterceptor do
  @moduledoc """
  Turns an `ExUnit.AssertionError` raised inside Workflow or Activity code into a typed,
  non-retryable `Temporal.Failure.ApplicationError`.

  A raw `ExUnit.AssertionError` crossing the SDK boundary is just an error with an unhelpful name
  and a message the failure converter never sees. Converting it means the assertion text survives
  into the failure the test reads back, and `Temporal.Testing.assertion_error?/1` can tell an
  assertion apart from an unrelated failure that also happens to fail the execution.
  `Temporal.Testing.TestWorkflowEnvironment` installs it by default.

  ## What actually happens per stage

  Interception is uniform; the consequence is not. Be precise about this, because it decides
  whether installing the interceptor is enough on its own:

    * `:execute_activity` — becomes an Activity failure. This is the stage where `non_retryable`
      is load-bearing: it rides the `ApplicationFailureInfo` to the server, which stops retrying
      the Activity rather than running the doomed assertion to the retry policy's limit.
    * `:handle_update` — becomes an Update failure, returned to whoever called the Update. The
      Workflow keeps running.
    * `:validate_update` — becomes a rejection; the Update never runs and nothing is written to
      history.
    * `:handle_query` — becomes a failed Query result, returned to the caller.
    * `:execute_workflow` and `:handle_signal` — reach the Workflow's top-level catch-all and fail
      the *Workflow Task*, which the server redelivers forever. `non_retryable` does nothing here:
      the only thing that ends the execution instead is the Worker's
      `:workflow_failure_error_types` naming `Temporal.Failure.ApplicationError`, and that option
      defaults to `[]`.

  So for the two stages that hang a test, the interceptor is necessary and not sufficient. Start
  Workers with `Temporal.Testing.TestWorkflowEnvironment.start_worker/2`, which sets that option;
  a Worker started by hand with the default `[]` still hangs on a failed assertion in a Workflow
  body or a Signal handler, however this interceptor rewrites the error.
  """

  @behaviour Temporal.Common.Interceptor

  @type_name "AssertionError"

  @operations [
    :execute_workflow,
    :execute_activity,
    :handle_signal,
    :handle_update,
    :validate_update,
    :handle_query
  ]

  @impl true
  def operations, do: @operations

  @impl true
  def intercept(_operation, input, next) do
    next.(input)
  rescue
    error in ExUnit.AssertionError ->
      reraise %Temporal.Failure.ApplicationError{
                message: ExUnit.AssertionError.message(error),
                type: @type_name,
                non_retryable: true
              },
              __STACKTRACE__
  end

  @doc false
  @spec type_name() :: String.t()
  def type_name, do: @type_name
end
