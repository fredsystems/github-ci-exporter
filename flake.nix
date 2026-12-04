{
  description = "Prometheus exporter for GitHub issues, pull requests, and Actions CI state";

  inputs = {
    precommit.url = "github:FredSystems/pre-commit-checks";
    nixpkgs.url = "github:nixos/nixpkgs/nixos-unstable";
  };

  outputs =
    {
      self,
      precommit,
      nixpkgs,
      ...
    }:
    let
      inherit (nixpkgs) lib;
      systems = precommit.lib.supportedSystems;
      forAllSystems = lib.genAttrs systems;

      pkgsFor =
        system:
        import nixpkgs {
          inherit system;
          overlays = [ precommit.overlays.rust ];
        };

      # The one Rust toolchain: package build, dev shell and lint hooks.
      rustToolchainFor = system: (pkgsFor system).rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;
    in
    {
      overlays.default = final: _prev: {
        github-ci-exporter = self.packages.${final.stdenv.hostPlatform.system}.github-ci-exporter;
      };

      nixosModules.default = import ./nix/nixos-module.nix { inherit self; };

      packages = forAllSystems (
        system:
        let
          pkgs = pkgsFor system;
          rustToolchain = rustToolchainFor system;
          rustPlatform = pkgs.makeRustPlatform {
            cargo = rustToolchain;
            rustc = rustToolchain;
          };
        in
        rec {
          default = github-ci-exporter;
          github-ci-exporter = rustPlatform.buildRustPackage {
            pname = "github-ci-exporter";
            version = "0.1.0";
            src = lib.cleanSource ./.;
            cargoLock.lockFile = ./Cargo.lock;
            cargoBuildFlags = [
              "--package"
              "github-ci-exporter"
            ];
            # xtask is dev tooling and pulls in a much larger tree; it is not
            # part of the shipped artifact.
            cargoTestFlags = [
              "--package"
              "github-ci-exporter"
            ];
            nativeBuildInputs = [ pkgs.pkg-config ];
            buildInputs = [ pkgs.aws-lc ];
            meta = {
              description = "Prometheus exporter for GitHub issues, PRs, and Actions CI state";
              homepage = "https://github.com/fredsystems/github-ci-exporter";
              license = lib.licenses.mit;
              mainProgram = "github-ci-exporter";
            };
          };
        }
      );

      # NOTE: `nix flake check` will attempt to build `pre-commit-run`, which
      # runs the cargo-driven hooks (clippy, xtask-check) inside the Nix
      # sandbox. The sandbox has no network, so cargo cannot reach
      # index.crates.io and the build fails. This is inherent to the shared
      # ruleset and matches the other Rust repos using it.
      #
      # Validate with `pre-commit run --all-files` inside `nix develop`, which
      # is exactly what CI does. Use `nix flake check --no-build` for a
      # pure-evaluation check.
      checks = forAllSystems (system: {
        pre-commit-check = precommit.lib.mkCheck {
          inherit system;
          src = ./.;
          check_rust = true;
          rustToolchain = rustToolchainFor system;
          enableXtask = true;
          rust_options.xtaskCheck = "pc";
          extraExcludes = [ "^Cargo\\.lock$" ];
        };
      });

      devShells = forAllSystems (
        system:
        let
          pkgs = pkgsFor system;
          chk = self.checks.${system}."pre-commit-check";
          # The same toolchain the package builds with and the hooks lint
          # with, so cargo and rustc cannot drift (E0514, "compiled by an
          # incompatible version of rustc").
          rustToolchain = rustToolchainFor system;
          ciRustTools = [
            pkgs.cargo-deny
            pkgs.cargo-machete
            pkgs.cargo-make
            pkgs.markdownlint-cli2
            pkgs.typos
          ]
          ++ lib.optionals pkgs.stdenv.hostPlatform.isLinux [
            # FIXME: drop once nixpkgs builds cargo-llvm-cov against the LLVM that
            # rustc 1.99 emits profiles for; its test suite fails on the profraw
            # version mismatch, but the tool works with the toolchain llvm-tools.
            (pkgs.cargo-llvm-cov.overrideAttrs { doCheck = false; })
          ];
          # `promtool` and `jq` are here because the alert rules and dashboards
          # consumed by the nixos repo are authored/validated against this
          # exporter's metric names.
          devOnlyTools = [
            pkgs.gh
            pkgs.jq
            pkgs.prometheus
          ];
          mkExporterShell =
            extraTools:
            pkgs.mkShell {
              buildInputs = [ rustToolchain ] ++ chk.enabledPackages ++ ciRustTools ++ extraTools;
              shellHook = ''
                ${chk.shellHook}
                alias pre-commit="pre-commit run --all-files"
              '';
            };
        in
        {
          default = mkExporterShell devOnlyTools;
          ci = mkExporterShell [ ];
        }
      );
    };
}
