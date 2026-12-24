# Worker and agent units shared by the NixOS module and the flakelet.
# The worker runs unprivileged and leases every build to a per-uid,
# socket-activated agent, which owns the builder process and its user
# namespace, so builds survive worker restarts. The worker is a
# DynamicUser: a host that defines tribuchet statically wins. Agents
# drop to a numeric uid of their own, as their count is only known at
# boot.
{
  pkgs,
  lib,
  package,
  # unit names differ: tribuchet-worker / tribuchet-agent@ vs <name> / <name>-agent@
  workerUnit,
  agentUnit,
  # integer or "auto" (one per CPU, decided by a generator on the machine)
  agents,
  agentUidBase,
  keyFile,
  workerToml,
}:
assert lib.assertMsg (agentUidBase >= 98303) "agentUidBase must be at least 98303";
let
  auto = agents == "auto";
  agentIds = map toString (lib.range 1 agents);
  agentSocket = i: "${agentUnit}${i}.socket";
  stateDir = "/var/lib/tribuchet/a%i";
  # ExecStart cannot do arithmetic or resolve the worker's uid. The
  # agents' uids start in the middle of the 64K uids below the blocks,
  # so that a container given those does not find its nobody among them.
  agentStart = pkgs.writeShellScript "tribuchet-agent" ''
    exec ${lib.getExe' package "tribuchet"} agent \
      --uid "$(( ${toString agentUidBase} - 32768 + $1 ))" \
      --state-dir "/var/lib/tribuchet/a$1" \
      --uid-base "$(( ${toString agentUidBase} + ($1 - 1) * 65536 ))" \
      --worker-uid "$(${lib.getExe' pkgs.coreutils "id"} -u tribuchet)"
  '';
in
{
  # Not under a RuntimeDirectory: systemd creates the socket parents and
  # nothing removes them while agents keep running across worker stops.
  agentSocketsDir = "/run/tribuchet/agents";

  generators = lib.optionalAttrs auto {
    agents = pkgs.writeShellScript "tribuchet-agents" ''
      exec ${lib.getExe' package "tribuchet"} agent-generator \
        --worker-unit ${workerUnit}.service --template ${agentSocket ""} "$@"
    '';
  };

  agentInstances = lib.optionals (!auto) agentIds;

  # The socket mode is open because the agent itself only accepts
  # connections from the worker uid.
  agentSocketConfig = {
    description = "tribuchet build agent %i socket";
    wantedBy = [ "sockets.target" ];
    before = [ "${workerUnit}.service" ];
    socketConfig = {
      ListenStream = "/run/tribuchet/agents/%i.sock";
      SocketMode = "0666";
    };
  };

  agentServiceConfig = {
    description = "tribuchet build agent %i";
    # Exiting after every build is the agent's normal lifecycle.
    unitConfig.StartLimitIntervalSec = 0;
    # One build per activation: let it finish, the next lease runs the
    # new ExecStart.
    restartIfChanged = false;
    serviceConfig = {
      ExecStart = "${agentStart} %i";
      # Not DynamicUser: it forces RestrictSUIDSGID, whose filter builds
      # inherit and which fails every openat2 with ENOSYS. The rest of
      # what it implies follows, but for RemoveIPC, which needs User=:
      # the agent makes no IPC objects, and builds have a namespace.
      RestrictSUIDSGID = false;
      NoNewPrivileges = true;
      PrivateTmp = true;
      ProtectSystem = "strict";
      ProtectHome = "read-only";
      # The agent gives the state dir to the worker and the uid block;
      # the per-build scratch dirs in it are world-writable.
      ExecStartPre = [
        # scratch may belong to a previous uid
        "+${pkgs.coreutils}/bin/rm -rf ${stateDir}/scratch"
        "+${pkgs.coreutils}/bin/install -d -m 0730 ${stateDir}"
      ];
      ReadWritePaths = "/var/lib/tribuchet";
      # Writing the uid/gid maps of the agent's user namespace needs
      # CAP_SETUID/CAP_SETGID over the uid block, dropped right after.
      # CAP_CHOWN stays: each build cgroup is handed to its mapped root.
      CapabilityBoundingSet = [
        "CAP_SETUID"
        "CAP_SETGID"
        "CAP_CHOWN"
      ];
      # the per-build cgroup the sandbox roots its cgroup namespace in
      Delegate = true;
      # Builders inherit these; match nix-daemon to avoid EMFILE and EAGAIN.
      LimitNOFILE = 1048576;
      TasksMax = 1048576;
      Environment = "RUST_LOG=info";
    };
  };

  workerServiceConfig = {
    description = "tribuchet build worker";
    wantedBy = [ "multi-user.target" ];
    # the agent sockets must exist before the worker leases builds
    wants = lib.optionals (!auto) (map agentSocket agentIds);
    after = lib.optionals (!auto) (map agentSocket agentIds);
    # The agents refuse to start without it, and the worker would wait.
    unitConfig.AssertControlGroupController = "v2";
    serviceConfig = {
      Type = "notify";
      DynamicUser = true;
      User = "tribuchet";
      WatchdogSec = "30";
      ExecStart = "${lib.getExe' package "tribuchet"} worker --config ${workerToml}";
      # Running builds live in the agent services and are re-adopted by
      # the next worker instance.
      StateDirectory = "tribuchet/worker";
      Environment = [
        "RUST_LOG=info"
      ]
      ++ lib.optional (keyFile != null) "TRIBUCHET_KEY=%d/worker-key";
      ProtectHome = true;
      Restart = "on-failure";
    }
    // lib.optionalAttrs (keyFile != null) {
      LoadCredential = "worker-key:${keyFile}";
    };
  };
}
