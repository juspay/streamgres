{
  description = "The Streamgres ticket desk: Postgres with logical replication, and the desk reading through Streamgres";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
    process-compose-flake.url = "github:Platonic-Systems/process-compose-flake";
    services-flake.url = "github:juspay/services-flake";
  };

  outputs = inputs: inputs.flake-parts.lib.mkFlake { inherit inputs; } {
    systems = [ "aarch64-darwin" "x86_64-darwin" "x86_64-linux" "aarch64-linux" ];
    imports = [ inputs.process-compose-flake.flakeModule ];

    perSystem = { self', pkgs, lib, ... }:
      let
        url = "postgresql://postgres@127.0.0.1:54329/ticketdesk";
        # Postgres 17 with logical replication on, and the `streamgres` publication in the `ticketdesk` database.
        postgres = {
          imports = [ inputs.services-flake.processComposeModules.default ];
          services.postgres.pg = {
            enable = true; package = pkgs.postgresql_17; dataDir = ".desk-pg"; superuser = "postgres"; port = 54329;
            settings = { wal_level = "logical"; max_replication_slots = 16; max_wal_senders = 16; };
            initialDatabases = [{ name = "ticketdesk"; schemas = [ (pkgs.writeText "publication.sql" "CREATE PUBLICATION streamgres FOR TABLES IN SCHEMA public;") ]; }];
          };
          # process-compose's own API server would take the desk's port 8080; stop the desk before Postgres so it drops its slot.
          cli.options = { no-server = true; ordered-shutdown = true; };
        };
      in
      {
        # The desk builds inside the whole workspace, two levels up.
        packages.ticket-desk = pkgs.rustPlatform.buildRustPackage {
          pname = "ticket-desk"; version = "0.1.0"; doCheck = false; meta.mainProgram = "desk";
          src = lib.fileset.toSource { root = ../..; fileset = lib.fileset.unions (map (p: ../.. + p) [ "/Cargo.toml" "/Cargo.lock" "/src" "/tests" "/examples" "/scripts/sql" "/README.md" ]); };
          cargoLock.lockFile = ../../Cargo.lock;
          cargoBuildFlags = [ "-p" "ticket-desk" ];
        };

        # `nix run .#desk`: Postgres, then the desk on http://127.0.0.1:8080 once Postgres is healthy; Ctrl-C lets the desk drop its slot.
        process-compose.desk = {
          imports = [ postgres ];
          settings.processes.desk = { command = lib.getExe self'.packages.ticket-desk; environment.DATABASE_URL = url; depends_on.pg.condition = "process_healthy"; shutdown.signal = 2; };
        };
        # `nix run .#postgres`: Postgres alone, for running the desk with cargo.
        process-compose.postgres = postgres;
        packages.default = self'.packages.desk;
        devShells.default = pkgs.mkShell { packages = with pkgs; [ cargo rustc clippy rustfmt postgresql_17 ]; };
      };
  };
}
