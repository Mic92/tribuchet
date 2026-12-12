# Four builds that each hold a worker slot for 30s. The cancel subtest
# starts them beside its own build on a worker with two slots (max-jobs
# is capped at its two build agents). The worker asks for its free slot
# plus one look-ahead build; the hub replaces its count at each request
# without counting builds in flight, so it may send one more. The last
# then waits in the hub's queue, and the hub cancels a build whose
# client left for it. That rests on message order: one more request of
# the worker (a heartbeat, or the one it sends when a build starts)
# reaching the hub before the one that asks for none would send the
# last build to the worker too.
{ bash }:
let
  mk =
    n:
    derivation {
      name = "tt-fill-${n}";
      system = "x86_64-linux";
      builder = builtins.storePath bash + "/bin/bash";
      args = [
        "-c"
        ''
          echo fill-marker-running >&2
          while [ $SECONDS -lt 30 ]; do :; done
          echo fill-done-$n > $out
        ''
      ];
      inherit n;
    };
in
[
  (mk "a")
  (mk "b")
  (mk "c")
  (mk "d")
]
