# Runs the system-call probe (syscalls.c) as the builder's only work.
{
  bash,
  probe,
  # keeps apart the build through tribuchet and the nix-daemon's own
  variant,
}:
derivation {
  name = "tt-syscalls-${variant}";
  system = "x86_64-linux";
  builder = builtins.storePath bash + "/bin/bash";
  args = [
    "-c"
    "${builtins.storePath probe} > $out"
  ];
}
