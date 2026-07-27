defmodule Temporal.Testing.AssertionInterceptorTest do
  use ExUnit.Case, async: true

  alias Temporal.Failure.ApplicationError
  alias Temporal.Testing.AssertionInterceptor

  defp run(fun),
    do: AssertionInterceptor.intercept(:execute_workflow, %{}, fn _input -> fun.() end)

  test "declares every stage that runs user code" do
    assert AssertionInterceptor.operations() == [
             :execute_workflow,
             :execute_activity,
             :handle_signal,
             :handle_update,
             :validate_update,
             :handle_query
           ]
  end

  test "converts assertions raised in Signal, Update, and Query handlers" do
    for operation <- [:handle_signal, :handle_update, :validate_update, :handle_query] do
      error =
        assert_raise ApplicationError, fn ->
          Temporal.Common.Interceptor.call([AssertionInterceptor], operation, %{}, fn _input ->
            assert 1 == 2
          end)
        end

      assert error.type == "AssertionError"
      assert error.non_retryable
      assert error.message =~ "1 == 2"
    end
  end

  test "passes a successful result through untouched" do
    assert run(fn -> :fine end) == :fine
  end

  test "converts an assertion error into a non-retryable ApplicationError" do
    error =
      assert_raise ApplicationError, fn ->
        run(fn -> assert 1 == 2 end)
      end

    assert error.type == "AssertionError"
    assert error.non_retryable
  end

  test "preserves the formatted assertion message" do
    error =
      assert_raise ApplicationError, fn ->
        run(fn -> assert 1 == 2 end)
      end

    assert error.message =~ "1 == 2"
  end

  test "leaves non-assertion errors alone so they still retry" do
    assert_raise ArgumentError, "unrelated", fn ->
      run(fn -> raise ArgumentError, "unrelated" end)
    end
  end

  test "leaves thrown values alone" do
    assert catch_throw(run(fn -> throw(:nope) end)) == :nope
  end

  test "works on the Activity stage too" do
    error =
      assert_raise ApplicationError, fn ->
        AssertionInterceptor.intercept(:execute_activity, %{}, fn _input ->
          assert false
        end)
      end

    assert error.type == "AssertionError"
  end

  describe "assertion_error?/1" do
    test "recognises a converted assertion failure" do
      error =
        assert_raise ApplicationError, fn ->
          run(fn -> assert 1 == 2 end)
        end

      assert Temporal.Testing.assertion_error?(error)
    end

    test "rejects other application errors" do
      refute Temporal.Testing.assertion_error?(%ApplicationError{
               message: "boom",
               type: "Other"
             })
    end

    test "rejects non-errors" do
      refute Temporal.Testing.assertion_error?(:ok)
    end
  end
end
