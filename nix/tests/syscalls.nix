# Runs the system-call probe (syscalls.c) as the builder's only work.
{
  bash,
  probe,
}:
derivation {
  name = "tt-syscalls";
  system = "x86_64-linux";
  builder = builtins.storePath bash + "/bin/bash";
  args = [
    "-c"
    "${builtins.storePath probe} > $out"
  ];
}
