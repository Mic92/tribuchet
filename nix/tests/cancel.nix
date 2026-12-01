# First run: the test kills the nix-build client mid-build while another
# build waits for a slot and expects the hub to cancel the build on the
# worker (14s after, well before the 60s are up). Second run: it must
# build to completion, proving the cancellation left no stale
# per-derivation state behind.
{ bash }:
derivation {
  name = "tt-cancel";
  system = "x86_64-linux";
  builder = builtins.storePath bash + "/bin/bash";
  args = [
    "-c"
    # logs roughly once a second: continuous output must not keep the
    # hub from noticing the departed client and cancelling the build
    ''
      echo cancel-marker-running >&2
      last=-1
      while [ $SECONDS -lt 60 ]; do
        if [ $SECONDS -gt $last ]; then last=$SECONDS; echo "still running $SECONDS" >&2; fi
      done
      echo cancel-done > $out
    ''
  ];
}
