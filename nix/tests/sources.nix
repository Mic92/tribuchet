# A build with two inputs by content: an input source
# (`builtins.toFile`, named only) and the output of a fixed-output
# derivation, which it reads. The hub logs the digest of the two as
# the build's sources.
{ bash }:
let
  sh = builtins.storePath bash + "/bin/bash";
  text = builtins.toFile "tt-sources-text" "text";
  fixed = derivation {
    name = "tt-sources-fixed";
    system = "x86_64-linux";
    builder = sh;
    args = [
      "-c"
      "printf a > $out"
    ];
    outputHashAlgo = "sha256";
    outputHashMode = "flat";
    outputHash = "ca978112ca1bbdcafac231b39a23dc4da786eff8147c4e72b9807785afee48bb";
  };
in
derivation {
  name = "tt-sources";
  system = "x86_64-linux";
  builder = sh;
  args = [
    "-c"
    "read -r a < ${fixed}; [ \"$a\" = a ] && echo sources-ok > $out"
  ];
  # Kept as attributes, which the e2e test reads back.
  inherit text fixed;
}
