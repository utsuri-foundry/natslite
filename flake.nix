{
  description = "natslite: a small NATS client for JetStream pull consumers";

  inputs = {
    # Go 1.26.10. Move it deliberately, with CI, in one change.
    nixpkgs.url = "github:NixOS/nixpkgs/48526c34d64d9c42559a1939a69da7bc44f55392";
  };

  outputs = { self, nixpkgs }:
    let
      systems = [ "x86_64-linux" "aarch64-linux" "x86_64-darwin" "aarch64-darwin" ];
      forAll = f: nixpkgs.lib.genAttrs systems (system: f nixpkgs.legacyPackages.${system});
    in
    {
      devShells = forAll (pkgs: {
        default = pkgs.mkShell {
          packages = with pkgs; [ go gopls govulncheck gnumake stdenv.cc cacert git ];
          # Nix owns the compiler; never let go download another toolchain.
          GOTOOLCHAIN = "local";
        };
      });
    };
}
