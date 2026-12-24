{ bash }:
let
  mk =
    n:
    derivation {
      name = "tt-par-${n}";
      system = "x86_64-linux";
      builder = builtins.storePath bash + "/bin/bash";
      # busy-wait 15s, writing its start and end on the worker's clock: two
      # of these overlapped iff each started before the other ended
      args = [
        "-c"
        "s=$EPOCHREALTIME; while [ $SECONDS -lt 15 ]; do :; done; echo \"$s $EPOCHREALTIME\" > $out"
      ];
      inherit n;
    };
in
[
  (mk "a")
  (mk "b")
]
