{
  description = "Orchestrate's Nexus, paired translator, and clients";

  inputs.base.url = "github:LiGoldragon/build-base/a019d3d7daedec5f799fbd11ec85b432a36eb15a";

  outputs =
    { base, ... }:
    base.lib.workspaceOutputs {
      cargoNix = ./Cargo.nix;
      extraChecks =
        { pkgs, tests, toolchain, ... }:
        {
          # build.rs compares both authored call projections with the committed Rust.
          # Reuse the same derivation as the wire member check.
          wire-generated = tests.orchestrate-wire;

          # Every member is rustfmt-clean, as `cargo fmt --all --check` reads it
          # in development; each generated module is kept out by its
          # `#[rustfmt::skip]`.
          fmt = pkgs.runCommand "orchestrate-fmt" { nativeBuildInputs = [ toolchain ]; } ''
            export HOME="$TMPDIR"
            cd ${./.}
            cargo fmt --all --check
            touch "$out"
          '';
        };
    };
}
