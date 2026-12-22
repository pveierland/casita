{
  description = "Content-addressed storage for Cargo build artifacts";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";

  outputs =
    { nixpkgs, self }:
    let
      inherit (nixpkgs) lib;

      eachSystem =
        f:
        lib.genAttrs [
          "aarch64-linux"
          "x86_64-linux"
        ] (system: f nixpkgs.legacyPackages.${system});
    in
    {
      formatter = eachSystem (pkgs: pkgs.nixfmt-tree);

      packages = eachSystem (pkgs: rec {
        casita-cargo-storage = pkgs.callPackage ./nix/casita-cargo-storage.nix { src = self; };
        default = casita-cargo-storage;
      });
    };
}
