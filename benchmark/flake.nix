{
  description = "Streamgres on 1 CPU core: the benchmark's tools";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

  outputs = { nixpkgs, ... }:
    let
      systems = [ "aarch64-darwin" "x86_64-darwin" "x86_64-linux" "aarch64-linux" ];
      each = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in {
      # `nix develop` in this folder: everything the justfile runs.
      devShells = each (pkgs: {
        default = pkgs.mkShell {
          packages = [
            pkgs.just
            pkgs.podman
            pkgs.cargo
            pkgs.rustc
            # psutil for the host sampler, matplotlib for `just charts`.
            (pkgs.python3.withPackages (p: [ p.psutil p.matplotlib ]))
          ];
        };
      });
    };
}
