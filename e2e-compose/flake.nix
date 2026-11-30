{
  description = "workerQueues Multi-Container E2E Benchmark Environment (Podman Compose + Valkey + Rails/Sidekiq + GHC 9.12)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = import nixpkgs { inherit system; };
        hlib = pkgs.haskell.lib.compose;
        relax = pkg: hlib.dontCheck (hlib.doJailbreak (hlib.markUnbroken pkg));

        hpkgs = pkgs.haskell.packages.ghc912.override {
          overrides = hfinal: hprev: {
            pqueue        = relax hprev.pqueue;
            beam-core     = relax hprev.beam-core;
            beam-migrate  = relax hprev.beam-migrate;
            beam-postgres = relax hprev.beam-postgres;
            beam-sqlite   = relax hprev.beam-sqlite;
            workerQueues  = hfinal.callCabal2nix "workerQueues" ./.. { };
          };
        };
      in
      {
        packages.default = hpkgs.workerQueues;

        devShells.default = hpkgs.shellFor {
          packages = p: [ p.workerQueues ];

          nativeBuildInputs = [
            # Container orchestration & Valkey CLI
            pkgs.podman
            pkgs.podman-compose
            pkgs.valkey
            pkgs.jq
            pkgs.curl

            # Ruby & Sidekiq toolchain for local/container inspection
            pkgs.ruby_3_3
            pkgs.bundler

            # Haskell GHC 9.12 toolchain
            hpkgs.ghc
            pkgs.cabal-install
            pkgs.pkg-config
          ];

          buildInputs = [
            pkgs.postgresql.lib
            pkgs.postgresql
            pkgs.sqlite
            pkgs.zlib
          ];

          shellHook = ''
            export PKG_CONFIG_PATH="${pkgs.postgresql.lib}/lib/pkgconfig:${pkgs.sqlite.dev}/lib/pkgconfig:$PKG_CONFIG_PATH"
            echo "================================================================================"
            echo "  workerQueues E2E Podman-Compose Benchmark Environment"
            echo "  - Podman:         $(podman --version)"
            echo "  - Podman-Compose: $(podman-compose --version | head -n 1)"
            echo "  - Valkey CLI:     $(valkey-cli --version)"
            echo "  - Ruby:           $(ruby --version)"
            echo "  - GHC:            $(ghc --numeric-version)"
            echo "================================================================================"
            echo "Run './run-e2e-bench.sh' (or 'podman-compose up --build') to execute the benchmark."
          '';
        };
      }
    );
}
