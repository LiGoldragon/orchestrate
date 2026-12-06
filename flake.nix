{
  description = "Orchestrate's Nexus, paired translator, and clients";

  inputs.base.url = "github:LiGoldragon/build-base/a019d3d7daedec5f799fbd11ec85b432a36eb15a";

  outputs =
    { base, ... }:
    base.lib.workspaceOutputs {
      cargoNix = ./Cargo.nix;
    };
}
