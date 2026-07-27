# Unified umbrella coverage runner. Unlike `mix test --cover`, this instruments every application
# in the same VM so integration tests contribute coverage to Worker, Workflow, Client, and Common.
ExUnit.start(autorun: false)

unless System.get_env("TEMPORAL_INTEGRATION") == "1" do
  ExUnit.configure(exclude: [:integration, :sandbox])
end

root = File.cwd!()

apps =
  root
  |> Path.join("apps/*/mix.exs")
  |> Path.wildcard()
  |> Enum.map(&(&1 |> Path.dirname() |> Path.basename()))

tools_ebin =
  :code.root_dir()
  |> List.to_string()
  |> Path.join("lib/tools-*/ebin")
  |> Path.wildcard()
  |> List.first()

if is_nil(tools_ebin), do: raise("OTP tools application is required for coverage")

Code.prepend_path(tools_ebin)
{:ok, _applications} = Application.ensure_all_started(:tools)
:cover.start()

app_modules =
  Map.new(apps, fn app ->
    ebin = Path.join([root, "_build", "test", "lib", app, "ebin"])

    modules =
      if File.dir?(ebin) do
        ebin
        |> String.to_charlist()
        |> :cover.compile_beam_directory()
        |> Enum.flat_map(fn
          {:ok, module} -> [module]
          module when is_atom(module) -> [module]
          _ -> []
        end)
      else
        []
      end

    {app, modules}
  end)

root
|> Path.join("apps/*/test/**/*_test.exs")
|> Path.wildcard()
|> Enum.sort()
|> Enum.each(&Code.require_file/1)

test_result = ExUnit.run()

module_coverage = fn module ->
  case :cover.analyse(module, :coverage, :module) do
    {:ok, {^module, {covered, not_covered}}} -> {covered, not_covered}
    _ -> {0, 0}
  end
end

IO.puts("\nUnified umbrella coverage")

{total_covered, total_not_covered, app_percentages} =
  Enum.reduce(app_modules, {0, 0, %{}}, fn {app, modules},
                                          {all_covered, all_not_covered, percentages} ->
    {covered, not_covered} =
      Enum.reduce(modules, {0, 0}, fn module, {covered, not_covered} ->
        {module_covered, module_not_covered} = module_coverage.(module)
        {covered + module_covered, not_covered + module_not_covered}
      end)

    total = covered + not_covered
    percentage = if total == 0, do: 0.0, else: covered * 100 / total
    IO.puts("#{app}: #{Float.round(percentage, 2)}% (#{covered}/#{total})")

    {
      all_covered + covered,
      all_not_covered + not_covered,
      Map.put(percentages, app, percentage)
    }
  end)

total = total_covered + total_not_covered
percentage = if total == 0, do: 0.0, else: total_covered * 100 / total
IO.puts("TOTAL: #{Float.round(percentage, 2)}% (#{total_covered}/#{total})")

if System.get_env("COVERAGE_MODULES") == "1" do
  IO.puts("\nPer-module coverage")

  app_modules
  |> Enum.flat_map(fn {app, modules} -> Enum.map(modules, &{app, &1}) end)
  |> Enum.sort_by(fn {app, module} -> {app, inspect(module)} end)
  |> Enum.each(fn {app, module} ->
    {covered, not_covered} = module_coverage.(module)
    module_total = covered + not_covered
    module_percentage = if module_total == 0, do: 0.0, else: covered * 100 / module_total

    IO.puts(
      "#{app}/#{inspect(module)}: #{Float.round(module_percentage, 2)}% " <>
        "(#{covered}/#{module_total})"
    )
  end)
end

:cover.stop()

threshold = System.get_env("COVERAGE_THRESHOLD", "0") |> Float.parse() |> elem(0)

app_thresholds =
  System.get_env("COVERAGE_APP_THRESHOLDS", "")
  |> String.split(",", trim: true)
  |> Map.new(fn entry ->
    case String.split(entry, "=", parts: 2) do
      [app, value] when app != "" and value != "" ->
        case Float.parse(value) do
          {threshold, ""} -> {app, threshold}
          _invalid -> raise "invalid application coverage threshold: #{inspect(entry)}"
        end

      _invalid ->
        raise "invalid application coverage threshold: #{inspect(entry)}"
    end
  end)

failed_app_thresholds =
  Enum.flat_map(app_thresholds, fn {app, app_threshold} ->
    case Map.fetch(app_percentages, app) do
      {:ok, actual} when actual >= app_threshold -> []
      {:ok, actual} -> [{app, actual, app_threshold}]
      :error -> [{app, :missing, app_threshold}]
    end
  end)

Enum.each(failed_app_thresholds, fn
  {app, :missing, app_threshold} ->
    IO.puts(:stderr, "Coverage application #{app} was not found (threshold #{app_threshold}%)")

  {app, actual, app_threshold} ->
    IO.puts(
      :stderr,
      "Coverage for #{app} is #{Float.round(actual, 2)}%, below #{app_threshold}%"
    )
end)

cond do
  test_result.failures > 0 -> System.halt(1)
  percentage < threshold ->
    IO.puts(:stderr, "Coverage #{Float.round(percentage, 2)}% is below #{threshold}%")
    System.halt(2)

  failed_app_thresholds != [] ->
    System.halt(3)

  true ->
    :ok
end
