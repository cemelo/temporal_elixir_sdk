{
  description = "Temporal Elixir SDK dev environment";

  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/nixos-25.11";
    nixpkgs-unstable.url = "github:nixos/nixpkgs/nixpkgs-unstable";
  };

  outputs = { nixpkgs, nixpkgs-unstable, ... }: {
    devShells = nixpkgs.lib.genAttrs
      [ "aarch64-darwin" "x86_64-linux" "aarch64-linux" ]
      (system:
        let
          pkgs = import nixpkgs { inherit system; };
          unstable = import nixpkgs-unstable { inherit system; };
        in
        {
          default = pkgs.mkShell {
            name = "temporal-elixir-sdk";

            packages = [
              unstable.beam.packages.erlang_28.elixir_1_19
              unstable.beam.packages.erlang_28.erlang
              unstable.buf
              unstable.protobuf
              unstable.protoc-gen-elixir
              pkgs.nodejs_24
            ];

            ERL_AFLAGS = "-kernel shell_history enabled";
            ELIXIR_ERL_OPTIONS = "+fnu";
          };
        });
  };
}
