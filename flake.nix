{
  description = "Streamgres, a query cache for PostgreSQL, and its ticket desk example";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";

  outputs = { self, nixpkgs }:
    let
      systems = [ "aarch64-darwin" "x86_64-darwin" "x86_64-linux" "aarch64-linux" ];
      each = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      packages = each (pkgs: {
        # The ticket desk, built from this checkout.
        desk = pkgs.rustPlatform.buildRustPackage {
          pname = "ticket-desk";
          version = "0.1.0";
          src = pkgs.lib.fileset.toSource {
            root = ./.;
            fileset = pkgs.lib.fileset.unions [ ./Cargo.toml ./Cargo.lock ./src ./tests ./examples ./scripts/sql ./README.md ];
          };
          cargoLock.lockFile = ./Cargo.lock;
          cargoBuildFlags = [ "-p" "ticket-desk" ];
          doCheck = false;
          meta.mainProgram = "desk";
        };

        # A local Postgres 17 for the desk: logical replication on, the `ticketdesk` database and the `streamgres` publication.
        postgres = pkgs.writeShellApplication {
          name = "desk-postgres";
          runtimeInputs = [ pkgs.postgresql_17 ];
          text = ''
            data="''${DESK_PGDATA:-$PWD/.desk-pg}"
            port="''${DESK_PGPORT:-54329}"
            if [ ! -s "$data/PG_VERSION" ]; then
              initdb -D "$data" -U postgres --auth=trust --encoding=UTF8 --locale=C >/dev/null
            fi
            postgres -D "$data" -p "$port" -c listen_addresses=127.0.0.1 -c unix_socket_directories= \
              -c wal_level=logical -c max_replication_slots=16 -c max_wal_senders=16 &
            pid=$!
            trap 'kill -INT "$pid"; wait "$pid"; exit 0' INT TERM
            until pg_isready -q -h 127.0.0.1 -p "$port" -U postgres -d postgres; do sleep 0.2; done
            sql() { psql -q -h 127.0.0.1 -p "$port" -U postgres "$@"; }
            if [ -z "$(sql -tAc "SELECT 1 FROM pg_database WHERE datname = 'ticketdesk'")" ]; then
              sql -c "CREATE DATABASE ticketdesk"
            fi
            sql -d ticketdesk -c "DO \$\$ BEGIN CREATE PUBLICATION streamgres FOR TABLES IN SCHEMA public; EXCEPTION WHEN duplicate_object THEN NULL; END \$\$;"
            echo "Postgres is up at postgresql://postgres@127.0.0.1:$port/ticketdesk (data in $data); Ctrl-C stops it."
            wait "$pid"
          '';
        };
      });

      apps = each (pkgs: {
        postgres = { type = "app"; program = "${self.packages.${pkgs.stdenv.hostPlatform.system}.postgres}/bin/desk-postgres"; };
        desk = { type = "app"; program = "${self.packages.${pkgs.stdenv.hostPlatform.system}.desk}/bin/desk"; };
      });

      devShells = each (pkgs: {
        default = pkgs.mkShell {
          packages = [ pkgs.cargo pkgs.rustc pkgs.clippy pkgs.rustfmt pkgs.postgresql_17 ];
        };
      });
    };
}
