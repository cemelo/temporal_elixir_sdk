[
  import_deps: [:protobuf],
  inputs: [
    "{mix,.formatter}.exs",
    "config/*.exs",
    "apps/*/{mix,.formatter}.exs",
    "apps/*/{lib,test}/**/*.{ex,exs}"
  ]
]
