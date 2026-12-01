# Worker and agent units shared by the NixOS module and the flakelet.
# The worker runs unprivileged and leases every build to a per-uid,
# socket-activated agent, which owns the builder process and its user
# namespace, so builds survive worker restarts. The worker is a
# DynamicUser, each agent a userdb record written before it starts: a
# host that defines tribuchet / tribuchet-agent-N statically wins.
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
let
  auto = agents == "auto";
  agentIds = map toString (lib.range 1 agents);
  agentSocket = i: "${agentUnit}${i}.socket";
  # agent i's user: unit name without the "@", plus "-user@i"
  agentUserUnit = "${lib.removeSuffix "@" agentUnit}-user@%i.service";
  stateDir = "/var/lib/tribuchet/a%i";
  # ExecStart cannot do arithmetic or resolve the worker's uid
  agentStart = pkgs.writeShellScript "tribuchet-agent" ''
    exec ${lib.getExe' package "tribuchet"} agent \
      --state-dir "/var/lib/tribuchet/a$1" \
      --uid-base "$(( ${toString agentUidBase} + ($1 - 1) * 65536 ))" \
      --worker-uid "$(${lib.getExe' pkgs.coreutils "id"} -u tribuchet)"
  '';
  # Agent i's user and group as userdb records, which nss-systemd
  # resolves by name and, through the links, by id. The id follows
  # from the name: the i-th below the agents' uid blocks.
  agentUser = pkgs.writeShellScript "tribuchet-agent-user" ''
    name=tribuchet-agent-$1 id=$(( ${toString agentUidBase} - $1 ))
    ${pkgs.coreutils}/bin/mkdir -p /run/userdb
    echo "{\"userName\":\"$name\",\"uid\":$id,\"gid\":$id}" > "/run/userdb/$name.user"
    echo "{\"groupName\":\"$name\",\"gid\":$id}" > "/run/userdb/$name.group"
    ${pkgs.coreutils}/bin/ln -sf "$name.user" "/run/userdb/$id.user" &&
      ${pkgs.coreutils}/bin/ln -sf "$name.group" "/run/userdb/$id.group"
  '';
  # The agents' users are userdb records: without nss-systemd no agent
  # could start. Refuse to start the worker instead, saying why.
  firstAgentUserUnit = lib.replaceStrings [ "%i" ] [ "1" ] agentUserUnit;
  checkAgentUser = pkgs.writeShellScript "${workerUnit}-check-agent-user" ''
    for db in passwd group; do
      ${lib.getExe' pkgs.getent "getent"} "$db" tribuchet-agent-1 >/dev/null || {
        echo "agent user tribuchet-agent-1 not in $db: the agents' users are systemd userdb records in /run/userdb, which resolve only on systemd 249 or later with systemd (nss-systemd) on the $db line of /etc/nsswitch.conf" >&2
        exit 1
      }
    done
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

  # Runs before the first start of its agent and stays active: agents
  # start too often to run it again each time. The agent only wants
  # it: stopping or restarting it leaves a running build alone.
  agentUserServiceConfig = {
    description = "tribuchet build agent %i user";
    serviceConfig = {
      Type = "oneshot";
      RemainAfterExit = true;
      ExecStart = "${agentUser} %i";
    };
  };

  agentServiceConfig = {
    description = "tribuchet build agent %i";
    wants = [ agentUserUnit ];
    after = [ agentUserUnit ];
    # Exiting after every build is the agent's normal lifecycle.
    unitConfig.StartLimitIntervalSec = 0;
    # One build per activation: let it finish, the next lease runs the
    # new ExecStart.
    restartIfChanged = false;
    serviceConfig = {
      ExecStart = "${agentStart} %i";
      # Not DynamicUser: it forces RestrictSUIDSGID, whose system-call
      # filter the builds inherit (openat2 fails with ENOSYS). What
      # else it implied stays, written out.
      User = "tribuchet-agent-%i";
      PrivateTmp = true;
      RemoveIPC = true;
      ProtectSystem = "strict";
      ProtectHome = "read-only";
      NoNewPrivileges = true;
      # Traverse-only: the per-build scratch dirs are world-writable for
      # the block, but their names are random.
      ExecStartPre = [
        # scratch may belong to a previous DynamicUser uid
        "+${pkgs.coreutils}/bin/rm -rf ${stateDir}/scratch"
        "+${pkgs.coreutils}/bin/install -d -m 0711 -o tribuchet-agent-%i -g tribuchet-agent-%i ${stateDir}"
      ];
      ReadWritePaths = "/var/lib/tribuchet";
      # Writing the uid/gid maps of the agent's user namespace needs
      # CAP_SETUID/CAP_SETGID over the uid block, dropped right after.
      # CAP_CHOWN stays: each build cgroup is handed to its mapped root.
      AmbientCapabilities = [
        "CAP_SETUID"
        "CAP_SETGID"
        "CAP_CHOWN"
      ];
      CapabilityBoundingSet = [
        "CAP_SETUID"
        "CAP_SETGID"
        "CAP_CHOWN"
      ];
      # the per-build cgroup the sandbox roots its cgroup namespace in
      Delegate = true;
      # Builders inherit this; match nix-daemon to avoid EMFILE.
      LimitNOFILE = 1048576;
      Environment = "RUST_LOG=info";
    };
  };

  workerServiceConfig = {
    description = "tribuchet build worker";
    wantedBy = [ "multi-user.target" ];
    # the agent sockets must exist before the worker leases builds;
    # checkAgentUser needs agent 1's record and user lookups up,
    # NixOS's nscd included (systemd.special(7))
    wants = [
      firstAgentUserUnit
    ]
    ++ lib.optionals (!auto) (map agentSocket agentIds);
    after = [
      firstAgentUserUnit
      "nss-user-lookup.target"
    ]
    ++ lib.optionals (!auto) (map agentSocket agentIds);
    serviceConfig = {
      Type = "notify";
      DynamicUser = true;
      User = "tribuchet";
      WatchdogSec = "30";
      ExecStartPre = checkAgentUser;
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
