{
  description = "Clojure core.async style channels and coroutines for Emacs Lisp";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    keg = {
      url = "github:conao3/keg.el";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    elsmith = {
      url = "github:conao3/rust-elsmith";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = {
    self,
    nixpkgs,
    ...
  } @ inputs: let
    systems = ["x86_64-linux" "aarch64-linux" "aarch64-darwin"];
    forAllSystems = f: nixpkgs.lib.genAttrs systems (system: f system nixpkgs.legacyPackages.${system});
    emacsFor = pkgs: pkgs.emacs31-nox;
    casyncFor = pkgs: let
      epkgs = pkgs.emacsPackagesFor (emacsFor pkgs);
    in
      epkgs.trivialBuild {
        pname = "casync";
        version = "0.1.0";
        src = nixpkgs.lib.fileset.toSource {
          root = ./.;
          fileset = ./casync.el;
        };
        packageRequires = [epkgs.async epkgs.iter2];
      };
  in {
    packages = forAllSystems (_: pkgs: {
      default = casyncFor pkgs;
    });

    devShells = forAllSystems (system: pkgs: {
      default = pkgs.mkShell {
        packages = [
          (emacsFor pkgs)
          pkgs.git
          pkgs.gnumake
          pkgs.jq
          inputs.keg.packages.${system}.default
          (inputs.elsmith.packages.${system}.default.overrideAttrs { doCheck = false; })
        ];
      };
    });

    formatter = forAllSystems (_: pkgs: pkgs.alejandra);
  };
}
