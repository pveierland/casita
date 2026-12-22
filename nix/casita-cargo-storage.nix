{
  lib,
  pkg-config,
  rustPlatform,
  src,
  zstd,
}:
rustPlatform.buildRustPackage {
  __structuredAttrs = true;

  pname = "casita-cargo-storage";
  version = (lib.importTOML ../crates/casita-cargo-storage/Cargo.toml).package.version;

  inherit src;

  # The workspace does not track a lockfile. This one belongs to the package.
  cargoLock = {
    lockFile = ./Cargo.lock;
    outputHashes."s3wal-0.1.0" = "sha256-5Tb8URLArcoZazSh2jzqo6D8tbqq+U17Cg/wFFXNHdw=";
  };

  postPatch = ''
    cp ${./Cargo.lock} Cargo.lock
  '';

  nativeBuildInputs = [ pkg-config ];

  # The Rust build hook selects the system library over the bundled copy.
  buildInputs = [ zstd ];

  cargoBuildFlags = [
    "--package"
    "casita-cargo-storage"
  ];

  # Run the tests of the service. Those of the storage library take far longer
  # and belong to the workspace.
  cargoTestFlags = [
    "--package"
    "casita-cargo-storage"
  ];

  meta = {
    description = "Serve shared Cargo build artifacts from a Casita repository";
    homepage = "https://github.com/pveierland/casita";
    license = lib.licenses.asl20;
    mainProgram = "casita-cargo-storage";
    platforms = lib.platforms.linux;
  };
}
