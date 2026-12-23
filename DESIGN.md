# tribuchet — remote build execution for Nix

RBE-style remote builder service driven by Nix's experimental
`external-builders` feature. A shim on the client machine receives the
build environment from Nix as JSON, forwards it to a local hub, which
schedules the build on a remote worker that executes the builder inside
its own sandbox.

## Why not the build-hook / `--builders` protocol?

The classic remote build protocol requires SSH reachability, nix on every
worker, and copies the full closure each time without a scheduler. The
external-builders interface gives us the complete, already-rewritten build
environment (builder, args, env, input closure, scratch output paths) and
lets us own transfer, scheduling, and execution.

## Key insight: scratch paths are identical on both sides

Nix hands the external builder *scratch* output paths and expects them to
be populated on exit. The worker sandbox writes to the very same scratch
paths; the shim unpacks the returned outputs at those paths unchanged. Nix
then performs self-reference rewriting, hashing, and registration itself.
No store-path rewriting in tribuchet and no drvPath needed. Workers run a
nix-daemon of their own: inputs are imported through it (AddToStoreNar),
so they are registered in the worker's Nix database and protected from
GC by per-build temp roots. The worker must be a trusted daemon user
(imports skip signature checks; transport authenticity comes from mTLS).

## Components (single binary, subcommands)

![Architecture](docs/architecture.svg)

## Build flow

1. Nix invokes `tribuchet attach <build.json>`. The shim parses build.json
   (version 1: builder, args, env, inputPaths, outputs, system, topTmpDir,
   tmpDirInSandbox) and submits a build request to the hub over a unix
   socket, followed by a zstd tar of its own `topTmpDir`: structured
   attrs / `passAsFile` place files there that env refers to via
   `tmpDirInSandbox` (`/build/.attrs.json` etc.). The hub only buffers
   and forwards that archive. It never reads client directories off
   disk.
2. Hub validates the request (store dir pinned to `/nix/store`, store-path
   basenames restricted to Nix's name charset, absolute builder,
   `tmpDirInSandbox` pinned to `/build`, no duplicate or input-aliasing
   outputs, tmp dir archive size capped) and dedupes by a hash of the
   request but its client's limits. Nix derives the scratch outputs
   deterministically from the drvPath, so submissions of the same
   derivation hash identically:
   a matching request attaches to the in-flight build's log and result,
   while a *different* request claiming an in-flight scratch path is
   rejected.
   Otherwise it queues the request for a worker matching `system` (and
   later: required features). A system no connected worker serves is
   rejected immediately; otherwise submitters block and Nix's max-jobs
   bounds parallelism.
3. Staging: the assignment carries the input closure, with a manifest
   (Nix db metadata plus chunk list) inline for paths the hub has
   chunked before and does not know the worker to have. The worker asks
   its nix-daemon (taking temp roots so GC cannot race the build) and
   answers with one Need: the paths it lacks and the chunks its store
   lacks. The hub streams manifests for those paths as it computes them
   and the chunks of every Need (see Chunked staging).
4. Worker imports missing inputs through its nix-daemon (which verifies
   the NAR hash and registers the path), constructs the sandbox, and
   executes `builder args…` with the env from build.json, cwd
   `/build`. Logs stream back live through hub to the shim's stdout/stderr
   (Nix shows them as ordinary build output).
5. On success the worker chunks every scratch output's NAR (bounded in
   size and by the build deadline, where the build has one) and
   announces the chunk manifests.
   The hub requests the chunks its cache lacks and assembles each NAR,
   checking every chunk's BLAKE3 against the manifest as it relays. The shim unpacks into a temp
   path next to each scratch path and renames into place only after the
   verified end-of-stream event, then exits 0. Builder failure ⇒ shim
   exits with the builder's status; Nix reports a normal build failure.

## Sandbox

We re-implement the sandbox rather than driving builds through the
worker's Nix (its daemon serves only as the input store).
Reference implementations: `nix/src/libstore/unix/build/` and
`nix/src/libstore/darwin/build/sandbox-defaults.sb`.

* Linux: `unshare(CLONE_NEWUSER|NEWNS|NEWPID|NEWIPC|NEWUTS)` (plus NEWNET
  unless fixed-output), then a fork so the builder execs as PID 1 of the
  new PID namespace — its death kills every descendant, so daemonized
  builder children cannot outlive the build. Input paths are bind-mounted
  read-only (`MS_NOSUID|MS_NODEV`) at their store paths inside a private
  root, scratch outputs are created in a writable store dir, the shipped
  tmp dir is bind-mounted at `tmpDirInSandbox`, minimal `/dev` (nodes,
  `/dev/shm` tmpfs, devpts), fresh `/proc`, loopback brought up, stub
  `/etc/passwd`, then `pivot_root` + detach of the old root. The uid is
  remapped via the user namespace (no separate build uid yet). When the
  worker's cgroup is delegated (systemd `Delegate=yes`), each build runs
  in its own cgroup with an optional `memory.max`, torn
  down via `cgroup.kill`. `--sandbox-bin-sh` binds a static shell at
  `/bin/sh` like Nix's busybox sandbox path. Builds requiring the
  `uid-range` system feature get a disjoint 65536-uid block (Nix's
  auto-allocate-uids scheme, root worker required), run as in-namespace
  root, and see their own delegated cgroup subtree at `/sys/fs/cgroup`
  — enough for systemd-nspawn inside the sandbox. `--emulate
  system=/path/to/static-qemu` advertises foreign systems; such builds
  get the emulator bound into the sandbox and registered in a per-userns
  binfmt_misc instance (kernel 6.7+); a nested user namespace drops the
  registration-time root back to uid 1000 for the build. On root
  workers with `/dev/net/tun`, fixed-output builds get a private
  network namespace with user-mode NAT (the embedded
  [presto-pasta](https://github.com/Mic92/presto-pasta) datapath, run
  by a helper process that drops to an unprivileged uid) instead of
  the host namespace: host abstract sockets and loopback services are
  unreachable. The worker's `[fod-network]` setting adds an ordered
  allow/deny rule list (destination CIDR or the `private` keyword,
  protocol, ports/port ranges; first match wins) evaluated for every
  outbound connection of such builds.
* macOS: no mount namespace, but inputs already live at their real
  /nix/store paths thanks to the daemon import. The worker leases each
  build to a per-uid agent (`tribuchet agent`, a socket-activated
  launchd daemon running as one of the `_tribuchetbldN` build users):
  the agent unpacks the shipped tmp dir into its own scratch dir,
  which becomes the cwd, and env values referencing the hub's
  `tmpDirInSandbox` (e.g. `/build` from a Linux hub) are rewritten to
  it, so no symlink is created at a hub-chosen path. The agent applies
  a deny-default Seatbelt profile via `sandbox_init_with_parameters`
  before exec'ing the builder, modeled on Nix's `sandbox-defaults.sb`
  (reads stay permissive; writes are scoped to the scratch dir,
  outputs, and specific device nodes; signals are limited to the
  sandbox). The agent and its builder share a uid, so the profile is
  the only wall between them: an escaped builder could tamper with its
  agent, but not with the worker or other builds. Since the agent, not
  the worker, owns the builder process, running builds survive worker
  restarts and are re-adopted.
* Fixed-output derivations are detected via the `outputHash` env var —
  or, under `__structuredAttrs`, inside the `__json` env blob — and get
  network access (no NEWNET on Linux, network allowance in the macOS
  profile).

Accepted tradeoffs: no recursive-nix, sandbox parity is ours to maintain,
trusted worker pool assumed (output authenticity rests on the
authenticated transport).

## Security

* Transport: mTLS by default; `tribuchet ca` issues the CA and
  per-worker certs (finite validity: 10y CA, 2y leaves; no revocation
  yet — rotate the CA if a worker key leaks). With `auth =
  "tailscale"` the listener runs plaintext and the hub asks
  tailscaled's LocalAPI `whois` for the peer's node name and ACL tags
  on each session, so WireGuard provides confidentiality/integrity
  and the tailnet provides identity (optionally gated to
  `tailscale-allowed-tags`).
* Output authenticity comes from the authenticated worker session
  (mTLS or tailnet identity). The hub checks every output chunk against
  the worker's manifest, the client's Nix computes narHash on import.
* The attach socket is group-restricted to `nixbld` (the hub refuses to
  start without that group). Request validation pins every client-chosen
  path.
* The worker validates everything the hub sends (build ids, store paths,
  builder, sandbox dir) before using it in filesystem operations — a
  compromised hub does not get filesystem primitives on workers.

## Scale & state

MVP targets 2–10 workers and a few clients: all scheduler state is in
memory. The one thing the hub keeps on disk is the build record, a
SQLite file (`[placement] record`, by default
`$XDG_STATE_HOME/tribuchet/record.sqlite`) with a row for every build
result that carries usage: the time, the system, the derivation's
name, the exit code and the usage, the build's id, dedupe key and
output; and a `dispatch` row for every dispatch, with the worker, the
session's admission, the cores the build is taken to use and the
worker's cores. It is appended to and never
changed, and what the hub learned of builds' cores is its fold, taken
at start. It is not a source of truth for scheduling: a hub whose
record is unreadable or of another schema starts from nothing
learned, as a hub without one, and does not write that file; one
whose record another hub writes folds what it reads and records
nothing. One thread commits the rows (WAL, every commit synced); a
batch whose commit fails is kept and committed with the next rows, so
the record stays the fold of what the hub learned. Alert on
`tribuchet_hub_record_uncommitted_rows`: rows wait in memory while
commits fail.

The hub's replay buffer is capped at 256 MiB per
build and slow dedupe subscribers are dropped rather than buffered.

### Chunked staging

A manifest is a path's FastCDC chunk boundaries and BLAKE3 hashes; the
worker answers with the chunks it lacks and only those are transferred.
Warm workers skip most bytes this way and re-staging a cached closure
costs one round trip. The hub remembers per session which paths a
worker has, so repeat builds carry bare path names only.

The path info for a manifest comes from the hub's own nix-daemon.
Once a failure of class c has repeated θ(c) times in a row on the same
request, as that build counts them, each client whose Nix builds it is
declined and the others fail, naming the cause; otherwise the build
waits, backing off from 1 s to 30 s without holding a connection, and
its clients are told once; once they have all been gone 10 s it fails,
as a dispatched build is cancelled (`hub/relay/daemon.rs`):

| class | θ |
|---|---|
| a refusal of the request, a handshake the hub cannot speak, a new connection closed before the handshake as the daemon's journal says it refuses the hub's user | 1 |
| a message the hub cannot read | 2 |
| a request the daemon drops as its journal says a worker crashed | 3 |
| anything else: a drop or close with no such word in the journal, no answer within a minute, a silent daemon's included | ∞ |

Both sides back this with an on-disk chunk store (hub:
`chunk-cache-bytes`, worker: `chunk-store-bytes`, 10 GiB default): append-only packs with S3-FIFO eviction, chosen over LRU
because cold stagings are one-hit-wonder scans. The store is never a
source of truth — a lost or corrupt chunk costs a re-transfer and the
daemon's NAR-hash check backstops correctness, so the whole directory
can be deleted at rest. A chunk evicted before use is requested again.

Hub restarts cancel nothing, without any state handoff: on SIGTERM the
hub exits once the build record's writer has committed the rows queued
to it (at most three commits, each waiting at most 5 s for SQLite's
lock, its sync unbounded; the service manager's stop timeout bounds the
rest, and the activated socket listens meanwhile), and the replacement
reconstructs its state from the edges and what it learned from the
record. Workers re-register and announce the dedupe keys of builds
they still hold (running, or finished but undelivered); attach clients
reconnect and resubmit the identical request, whose deterministic
dedupe key routes it back to the worker holding the build, which
resumes (or just re-delivers the finished result) instead of building
again.

Worker redeploys are plain unit restarts: builds run under the
per-uid agent services, which hold the log and exit status until a
worker collects them, and resume state is persisted in the build
dirs. The replacement worker re-adopts running builds from their
agents, supervises them to completion and redelivers finished
results. A worker runs min(`max-jobs`, reachable agents) builds. The
builds it adopts all count, also those past that bound: it starts no
new build until fewer run. An agent that takes the Adopt call and does
not answer it within 7 s does not hold up the worker's start. A build
with a deadline keeps its key, its slot and its agent until the agent
answers or the deadline passes; one without is dropped like a build
its agent no longer has. An agent answers Adopt and Status at once
whatever Kill or Finish it runs (each on a thread of its own; Kill,
Finish and Cleanup take turns, so no kill sweep kills another's
helper), and once a Start has registered its build. It does not while
a Start stages its build, while it runs a Cleanup, or for up to 10 s
behind a client that connects and sends nothing.
The hub covers the
session gap by requeueing instead of failing jobs whose worker
session died; the attached client sees a pause, not an error. A full
stop behaves the same way: builds keep running, and their results
wait on disk until a worker starts again (or expire undelivered).

## CPU arbitration

The worker's CPU arbiter (`worker/arbiter.rs`) has no setting: it is
on wherever it can run (below), and no option turns it off. While the
oldest parallel build (by its start, persisted with it, so the same
after a worker restart; ties by key) keeps every CPU busy, the other
parallel builds are frozen (`cgroup.freeze`). A thread samples every
build that has a cgroup each 200 ms (`SAMPLE_EVERY`): its threads in
state R, from /proc.

When a follower is frozen is the arbiter's rule, not a bound
(`Policy::step` in `worker/arbiter/policy.rs`). A build is parallel
once the mean of its runnable threads over its last `WINDOW` samples
(5, one second) reaches `PARALLEL_AT` (4, whatever the CPU count),
serial once it falls to `SERIAL_AT` (2), and keeps its phase in
between; the leader keeps every CPU busy at a sample at which it is not
frozen and its runnable threads are at least the worker's CPUs. Nothing
is frozen until the same leader has kept every CPU busy at every sample
for `SATURATED_FOR` (5 s), nor within `REFREEZE_AFTER` (5 s) of a thaw,
nor at a sample that thaws a build. Then each other build that may be
frozen is, if its mean has stayed at least `PARALLEL_AT` at every
sample at which it ran for `SATURATED_FOR`: one burst freezes nothing,
and a follower whose mean dips below `PARALLEL_AT` starts that count
again. So a follower is frozen no sooner than `SATURATED_FOR` after
both the leader's saturation and its own sustained parallel demand
began, and the rule sets no time by which it must be: how late depends
on when the two began, on the samples (`SAMPLE_EVERY` apart) and on the
host's load. The worker can still refuse
a freeze the rule asks for: when what the frozen builds would pin
together does not fit the memory rule below, or when its cgroup.freeze
cannot be written or the freeze is not reached within `FREEZE_TIMEOUT`
(5 s), after either of which that build is never frozen again.

A frozen build is thawed at the first sample at which the leader leaves
a CPU spare or has ended, when the memory rule needs the room, when its
lease ends, or when the freeze is not reached; nothing bounds how long
it may stay frozen otherwise. Builds stay frozen only while what they
pin together (each its memory.current less its page cache; swap is no
room) fits each capped cgroup's headroom and the host's MemAvailable
(`worker/arbiter/memory.rs`).

The worker freezes and thaws a build only through the write-only handle
on its cgroup.freeze that the build's agent sends with the lease; the
file stays the agent's, so neither the worker nor any build can open it
to write. No freeze outlives the worker that made it: the agent thaws
its build when the lease's connection ends, however the worker ended;
the worker unit's ExecStopPost thaws every frozen build cgroup of its
agents as root once the worker has exited; and a worker thaws, through
its handle, a build it adopts and finds frozen. Should the sampling
thread end, it thaws every build that has a handle and the arbiter is
off for the rest of that worker's life. None of these thaws asks who
froze the build: they also undo an operator's own freeze of a build's
cgroup. A freeze of the agent's unit is left alone by all of them.

Nothing is frozen on a kernel that does not count a cgroup's frozen
time (`frozen_usec`, before Linux 6.18; the worker says so at start),
where builds have no cgroup of their own or the agent sends no handle,
on macOS, or with `max-jobs = 1`.

The seven constants named above are constants in the source, not
settings, and none comes from a measurement. Measured on synthetic
workloads, an earlier form without a bound on frozen time finished
builds 7.1-8.2% earlier on average and the oldest 33-34% earlier; a
form with a bound (since dropped), re-measured on other workloads,
showed no mean gain and the oldest 18-21% earlier, and a later run of
it on a 4-vCPU mix of small builds found no measurable benefit, a
harness that could not test oversubscription. The form here was not
measured as it stands.

## Known limitations (MVP)

* Workers run up to `max-jobs` concurrent builds over one session; a
  build the arbiter has frozen holds its slot without running.
* The hub's tmp-dir tar and the worker's unpack walk their trees
  through directory fds with O_NOFOLLOW, but output packing (our NAR
  serializer) and unpacking (harmonia-file-nar) resolve paths. Output
  packing therefore trusts that nothing rewrites the finished build's output tree while
  it is being packed (builds run under disjoint uids, so only root or
  the same build could).
* Stopping the worker does not stop its running builds (KillMode=
  process); an operator who wants them gone must kill the build
  cgroups too.
* Results are kept until the hub acknowledges them, but log replay
  offsets advance when a chunk is handed to the session, so a few log
  lines in flight when a session dies are skipped on resume.
* Cancellation is lazy: a dispatched build whose attach clients are
  all gone is killed only after a grace period, and an abandoned
  queued job is dropped when a worker would have picked it up, not
  immediately.
* A build's timeout and max-silent-time count the time it runs: the
  time its cgroup was frozen (`frozen_usec` in `cgroup.stat.local`,
  Linux 6.18 or later; zero where there is no such count) is left
  out. The arbiter freezes builds (CPU arbitration, above); one
  frozen from outside and never thawed is ended by neither limit
  while its worker runs.
* With no bound on frozen time, a follower waits on the parallel
  builds older than it. A leader that hangs while spinning on every
  CPU holds every younger parallel build on its worker frozen until
  a limit of its own ends it: its running-time timeout
  (`build-timeout-secs`, 24 h by default, or its client's lesser one)
  or, where one is set, its max-silent-time if it writes no log or the
  worker's max-log-size if it writes too much (both off by default).
  The next oldest then leads. A build started later never leads over
  an older parallel one, so the wait can reach that timeout once for
  each older parallel build, and nothing but these limits bounds it.
* A producer's attach reads no hub event while it fetches a run's
  listener. A fetch that comes before the agent started the builder
  waits on the worker until the listener arrives or the run ends, a wait
  bounded by the worker's progress, not by a deadline of its own.
* A freeze still counts against wall-clock timers the worker does not
  own. A build's own (test drivers, watchdogs): one whose tests time
  out by the wall clock fails if it is frozen longer than their slack.
  A frozen fixed-output build's connections: the remote side's send or
  idle timeout. A Nix client's `timeout` and `max-silent-time` where
  Nix is not patched to leave them to the external builder: such a
  client counts both by the wall clock, and a frozen build writes no
  log, so its max-silent-time can end the attach during a freeze, and
  the build is then killed after the grace period.
* The frozen builds' memory rule is a margin, not a bound: a frozen
  build keeps what it has, and a leader that grows faster than one
  200 ms sample can still fill a capped slice.
* Dedupe attaches duplicates to the first attempt, so a transient
  failure propagates to all attached submitters (same as Buck2's RE
  dedupe behaviour).
* The Linux builder keeps the worker's kernel uid (remapped in the user
  namespace); there is no dedicated unprivileged build user yet.
* Input chunks are verified against the hub's manifest and the daemon
  checks the NAR hash the hub declared, but both come from the hub: the
  worker trusts the mTLS-authenticated hub for input content.

## Deployment

Hub and worker read their settings from TOML config files
(`--config`, default `/etc/tribuchet/{hub,worker}.toml`); only the
one-shot `attach` and `ca` commands take their parameters on the
command line. `nixosModules.default` ships hub and worker services
(`services.tribuchet-hub`, `services.tribuchet-worker`): the hub is
socket-activated, the worker unit delegates its cgroup subtree for
per-build limits and restarts on package bumps and settings changes
while running builds keep going (KillMode=process plus re-adoption).
The e2e test consumes the same module. macOS hosts use the
`darwinModules.default` nix-darwin module, which ships both services:
the hub adopts its listeners from launchd (`launch_activate_socket`,
the analogue of the socket-activated NixOS unit), the worker's
launchd daemon execs a stable symlink that activation flips before
restarting the daemon, and one socket-activated agent daemon per
build user runs the builds. Both hub and worker run as the
unprivileged `_tribuchet` user.

## Dynamic-derivation producers

A producer is a derivation requiring `builder-rpc-v0`: its builder gets
a socket to the client's store (`NIX_REMOTE`), through which it adds
objects and submits its outputs while it runs. Under Tribuchet its
builder runs on a worker, and attach carries each connection on that
socket to the client's.

* **Sole judge.** The client's Nix judges every operation a producer
  makes; Tribuchet carries each connection's bytes unchanged, in order,
  both ways, and parses none.
* **A connection each.** attach splices each accepted connection to
  one of its own to the client's socket, by a task of its own, both
  ways, half-close as half-close: a stalled connection delays no other.
* **Client socket.** build.json's tmpDir (topTmpDir/build) joined
  with `NIX_REMOTE`'s basename; never a constant.
* **No outputs.** A producer's run returns no scratch outputs: what it
  builds it submits to the client's Nix.
* **Gate.** Before a run's first byte reaches the client, attach sends
  RelayStarted naming a handoff token of the run it holds and waits for
  the hub's acknowledgement naming it, or for the run's end (a worker's
  exit code), after which no fresh run follows.
* **Attach exits last.** At a worker's exit code, attach splices each
  connection still queued on the listener and exits once every splice
  ended, since Nix checks the submissions once attach exits. At the
  hub's decline (222) the run was lost and may still run: attach aborts
  its splices instead, so nothing of it reaches the client after.
* **Identity includes the client.** A producer's request carries
  `attach_id`, 16 random bytes per attach process kept across its
  reconnects, which is in the dedupe key (`relay_started` and canLocal
  are not): an attach reconnecting rejoins its own run, another goal
  never joins it. A producer's request without one is refused.
* **Fetching the listener.** A listener attach fails to fetch is a loss
  of the run, not a failure: attach goes on. RelayReady{fresh} of
  another run makes attach close the listener it holds, abort its
  splices and close its gate (none carried a byte: a fresh run follows
  only a loss before any acknowledgement); one naming a token of the
  run held changes nothing.
* **Routing.** Where attach has no handoff socket (`--handoff-socket`),
  it declines a producer (222) whose Nix can build it or does not say.
  A producer placed on another worker is never fetched: attach is
  refused, "no such run on the local worker", and the run's handoff
  expires. A worker advertising `builder-rpc-v0` is not gated on its
  hub's version: on the hub's host both come from one configuration,
  so one predating producers meets an advertising worker only within a
  switch.
* **A client that cannot build it.** attach refuses, before submitting
  anything, a producer whose build.json says `canBuildLocally: false`:
  once its run reached that Nix, a lost run could only fail the build.
