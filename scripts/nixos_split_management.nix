{ rustfsSource, system ? "x86_64-linux" }:

let
  source = builtins.toPath rustfsSource;
  lock = builtins.fromJSON (builtins.readFile (source + "/flake.lock"));
  pin = lock.nodes.${lock.nodes.${lock.root}.inputs.nixpkgs}.locked;
  nixpkgs = builtins.fetchTarball {
    url = "https://codeload.github.com/${pin.owner}/${pin.repo}/tar.gz/${pin.rev}";
    sha256 = pin.narHash;
  };

  evaluate = consoleAddress:
    let
      nixos = import (nixpkgs + "/nixos/lib/eval-config.nix") {
        inherit system;
        modules = [
          (import (source + "/nix/rustfs-module.nix") {
            defaultPackage = _: throw "the fixture must supply an evaluation-only package";
          })
          ({ lib, pkgs, ... }: {
            system.stateVersion = "25.11";
            services.rustfs = {
              enable = true;
              consoleEnable = false;
              address = "0.0.0.0:9105";
              accessKeyFile = "/run/rustfs-fixture/access-key";
              secretKeyFile = "/run/rustfs-fixture/secret-key";
              package = pkgs.hello;
            } // lib.optionalAttrs (consoleAddress != null) { inherit consoleAddress; };
          })
        ];
      };
      unit = nixos.config.systemd.units."rustfs.service".text;
      expectedAddress = if consoleAddress == null then "127.0.0.1:9001" else consoleAddress;
      lib = nixos.pkgs.lib;
    in
    assert lib.hasInfix ''Environment="RUSTFS_CONSOLE_ENABLE=false"'' unit;
    assert lib.hasInfix ''Environment="RUSTFS_CONSOLE_ADDRESS=${expectedAddress}"'' unit;
    assert lib.hasInfix ''Environment="RUSTFS_ADDRESS=0.0.0.0:9105"'' unit;
    expectedAddress;
in
{
  caseId = "nixos.split-management-module";
  defaultManagementAddress = evaluate null;
  explicitManagementAddress = evaluate "[::1]:9755";
}
