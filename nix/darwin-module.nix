# nix-darwin module for the tribuchet hub and worker.
#
# Worker: runs unprivileged as _tribuchet and leases every build to a
# per-uid agent (_tribuchetbldN, socket-activated LaunchDaemon), which
# owns the builder process, so builds survive worker restarts. The
# daemon execs a stable symlink in the state dir, so the plist
# contains neither the package store path nor the settings (those
# live in /etc/tribuchet/worker.toml). Activation flips the symlink
# to the new package and restarts the daemon via launchctl kickstart.
#
# Hub: runs unprivileged as _tribuchet. launchd holds the attach
# socket and the worker port (the hub adopts them via
# launch_activate_socket), so hub restarts never refuse connections,
# clients just queue.
self:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.tribuchet-worker;
  hub = config.services.tribuchet-hub;
  defaultPackage = self.packages.${pkgs.stdenv.hostPlatform.system}.default;
  execLink = "${cfg.stateDir}/exec";
  label = "org.nixos.tribuchet-worker";
  format = pkgs.formats.toml { };
  # One per-uid build agent per concurrent build. With max-jobs unset
  # the worker uses min(cores, agents). Smaller ceiling than Linux
  # since each agent needs a hidden user account.
  agentCount = cfg.settings.max-jobs or 32;
  agentIds = lib.range 1 agentCount;
  # launchd cannot set a socket group and the rootless hub cannot
  # chown the socket, so this directory carries the nixbld restriction.
  attachDir = lib.escapeShellArg (dirOf (toString hub.socketPath));
  agentUser = i: "_tribuchetbld${toString i}";
  # launchd's default soft limit of 256 is inherited by builders.
  fileLimits.SoftResourceLimits.NumberOfFiles = 10240;
  # Not under /var/run: it is wiped at boot, nothing recreates the
  # directory, and launchd does not create parents of a socket path, so
  # every agent would fail launch_activate_socket after a reboot.
  agentSocketDir = "/var/lib/tribuchet/agents";
  agentSocket = i: "${agentSocketDir}/${toString i}.sock";
  # Short: the build dir below it holds unix sockets, and sun_path is 103
  # bytes on darwin, where /var also becomes /private/var.
  agentStateDir = i: "/var/tb/${toString i}";
  # nixbld gid: build users must be able to create their outputs in
  # the group-writable /nix/store.
  nixbldGid = config.ids.gids.nixbld;
  workerToml = format.generate "worker.toml" (
    {
      state-dir = toString cfg.stateDir;
      agent-sockets = map agentSocket agentIds;
    }
    // cfg.settings
  );
  hubToml = format.generate "hub.toml" (
    {
      socket = toString hub.socketPath;
      listen = "${hub.listenAddress}:${toString hub.port}";
      config-dir = toString hub.configDir;
    }
    // hub.settings
  );
in
{
  options.services.tribuchet-hub = {
    enable = lib.mkEnableOption "tribuchet build hub";
    package = lib.mkOption {
      type = lib.types.package;
      default = defaultPackage;
      defaultText = lib.literalExpression "tribuchet";
      description = "Package providing bin/tribuchet.";
    };
    listenAddress = lib.mkOption {
      type = lib.types.str;
      default = "0.0.0.0";
      description = "Address the worker-facing gRPC listener binds to.";
    };
    port = lib.mkOption {
      type = lib.types.port;
      default = 7437;
      description = "Port of the worker-facing gRPC listener.";
    };
    socketPath = lib.mkOption {
      type = lib.types.path;
      default = "/var/lib/tribuchet/hub/attach.sock";
      description = ''
        Unix socket `tribuchet attach` (Nix's external builder)
        connects to. Its directory is made root:nixbld 0750 at
        activation, so keep it out of /var/run (wiped at boot).
      '';
    };
    configDir = lib.mkOption {
      type = lib.types.path;
      default = "/etc/tribuchet";
      description = "Directory with the CA material and hub TLS key pair.";
    };
    settings = lib.mkOption {
      type = format.type;
      default = { };
      description = "Extra settings merged into hub.toml.";
    };
    logFile = lib.mkOption {
      type = lib.types.path;
      default = "/var/log/tribuchet-hub.log";
      description = "launchd stdout/stderr destination.";
    };
  };

  options.services.tribuchet-worker = {
    enable = lib.mkEnableOption "tribuchet build worker";
    package = lib.mkOption {
      type = lib.types.package;
      default = defaultPackage;
      defaultText = lib.literalExpression "tribuchet";
      description = "Package providing bin/tribuchet.";
    };
    stateDir = lib.mkOption {
      type = lib.types.path;
      default = "/var/lib/tribuchet/worker";
      description = "State directory: TLS material, build dirs, exec symlink.";
    };
    uid = lib.mkOption {
      type = lib.types.int;
      default = 400;
      description = "Uid of the _tribuchet worker user.";
    };
    gid = lib.mkOption {
      type = lib.types.int;
      default = 600;
      description = "Gid of the _tribuchet worker user's primary group.";
    };
    agentUidBase = lib.mkOption {
      type = lib.types.int;
      default = 401;
      description = "First uid of the _tribuchetbldN agent users (one per agent).";
    };
    settings = lib.mkOption {
      type = format.type;
      example = lib.literalExpression ''
        {
          hub = "https://hub.example.org:7437";
          max-jobs = 4;
        }
      '';
      description = ''
        Contents of worker.toml. Changes are applied by restarting
        the daemon at activation. The `hub` key is required.
      '';
    };
    logFile = lib.mkOption {
      type = lib.types.path;
      default = "/var/log/tribuchet-worker.log";
      description = "launchd stdout/stderr destination.";
    };
  };

  config = lib.mkMerge [
    # The nix-daemon rejects peers whose primary group is nixbld, so it
    # is only supplementary (needed for the attach directory).
    (lib.mkIf (hub.enable || cfg.enable) {
      users.knownUsers = [ "_tribuchet" ];
      users.knownGroups = [ "_tribuchet" ];
      users.groups._tribuchet.gid = cfg.gid;
      users.groups.nixbld.members = [ "_tribuchet" ];
      users.users._tribuchet = {
        uid = cfg.uid;
        gid = cfg.gid;
        home = "/var/empty";
        shell = "/usr/bin/false";
        description = "tribuchet";
      };
      nix.settings.trusted-users = [ "_tribuchet" ];
      # The hub TLS key pair and CA material must be readable by
      # _tribuchet only.
      system.activationScripts.preActivation.text = ''
        mkdir -p /etc/tribuchet
        chown -R ${toString cfg.uid} /etc/tribuchet
        chmod 0700 /etc/tribuchet
      '';
    })

    (lib.mkIf hub.enable {
      environment.etc."tribuchet/hub.toml".source = hubToml;
      launchd.daemons.tribuchet-hub.serviceConfig = {
        ProgramArguments = [
          (lib.getExe' hub.package "tribuchet")
          "hub"
          "--config"
          "/etc/tribuchet/hub.toml"
        ];
        UserName = "_tribuchet";
        # launchd owns the listeners (socket activation): the hub
        # adopts them by these names via launch_activate_socket, so
        # they keep accepting across hub restarts.
        Sockets = {
          attach = {
            SockPathName = toString hub.socketPath;
            # The socket itself is open. Its root:nixbld 0750 directory
            # (created below) restricts who can reach it, and the hub
            # refuses to serve without that restriction.
            SockPathMode = 438; # 0666
          };
          workers = {
            SockNodeName = hub.listenAddress;
            SockServiceName = toString hub.port;
          };
        };
        KeepAlive = true;
        RunAtLoad = true;
        StandardOutPath = toString hub.logFile;
        StandardErrorPath = toString hub.logFile;
        EnvironmentVariables.RUST_LOG = "info";
        # staging chunk cache; the rootless hub has no usable HOME
        EnvironmentVariables.XDG_CACHE_HOME = "/var/lib/tribuchet/hub/cache";
        # the known workers (state: the only copy)
        EnvironmentVariables.XDG_STATE_HOME = "/var/lib/tribuchet/hub/state";
      };
      system.activationScripts.preActivation.text = ''
        mkdir -p ${attachDir}
        mkdir -p /var/lib/tribuchet/hub/cache /var/lib/tribuchet/hub/state
        chown ${toString cfg.uid} /var/lib/tribuchet/hub/cache /var/lib/tribuchet/hub/state
        chown root:${toString nixbldGid} ${attachDir}
        chmod 0750 ${attachDir}
        touch ${lib.escapeShellArg (toString hub.logFile)}
        chown ${toString cfg.uid} ${lib.escapeShellArg (toString hub.logFile)}
      '';
    })

    (lib.mkIf cfg.enable {
      environment.etc."tribuchet/worker.toml".source = workerToml;

      # One build user per agent, in nixbld so they can create their
      # outputs in /nix/store.
      users.knownUsers = map agentUser agentIds;
      users.users = lib.mkMerge (
        map (i: {
          ${agentUser i} = {
            uid = cfg.agentUidBase + i - 1;
            gid = nixbldGid;
            home = "/var/empty";
            shell = "/usr/bin/false";
            description = "tribuchet build agent ${toString i}";
          };
        }) agentIds
      );

      launchd.daemons = lib.mkMerge (
        [
          {
            tribuchet-worker.serviceConfig = {
              inherit (fileLimits) SoftResourceLimits;
              ProgramArguments = [
                execLink
                "worker"
                "--config"
                "/etc/tribuchet/worker.toml"
              ];
              UserName = "_tribuchet";
              KeepAlive = true;
              RunAtLoad = true;
              StandardOutPath = toString cfg.logFile;
              StandardErrorPath = toString cfg.logFile;
              EnvironmentVariables.RUST_LOG = "info";
            };
          }
        ]
        # One socket-activated agent per build user. launchd owns the
        # socket, the agent starts on the first connection and exits
        # after each build's Cleanup. The socket mode is open because
        # the agent itself only accepts connections from the worker
        # uid (getpeereid).
        ++ map (i: {
          "tribuchet-agent-${toString i}".serviceConfig = {
            inherit (fileLimits) SoftResourceLimits;
            ProgramArguments = [
              (lib.getExe' cfg.package "tribuchet")
              "agent"
              "--state-dir"
              (agentStateDir i)
              "--worker-uid"
              (toString cfg.uid)
            ];
            UserName = agentUser i;
            # Agents exit after every build, do not throttle the relaunch.
            ThrottleInterval = 1;
            Sockets.agent = {
              SockPathName = agentSocket i;
              SockPathMode = 438; # 0666
            };
            StandardOutPath = "/var/log/tribuchet-agent-${toString i}.log";
            StandardErrorPath = "/var/log/tribuchet-agent-${toString i}.log";
            EnvironmentVariables.RUST_LOG = "info";
          };
        }) agentIds
      );

      # The symlink must point at the new package before launchd
      # (re)starts the daemon. The kickstart afterwards restarts the
      # worker on the new binary and settings; running builds stay in
      # their agents and are re-adopted.
      system.activationScripts.preActivation.text = ''
        mkdir -p ${agentSocketDir}
        chown root:daemon ${agentSocketDir}
        chmod 0755 ${agentSocketDir}
        mkdir -p ${lib.escapeShellArg (toString cfg.stateDir)}
        chown ${toString cfg.uid} ${lib.escapeShellArg (toString cfg.stateDir)}
        touch ${lib.escapeShellArg (toString cfg.logFile)}
        chown ${toString cfg.uid} ${lib.escapeShellArg (toString cfg.logFile)}
        ln -sfn ${lib.getExe' cfg.package "tribuchet"} ${lib.escapeShellArg execLink}
        ${lib.concatMapStrings (i: ''
          mkdir -p ${agentStateDir i}
          chown ${toString (cfg.agentUidBase + i - 1)} ${agentStateDir i}
          chmod 0700 ${agentStateDir i}
          touch /var/log/tribuchet-agent-${toString i}.log
          chown ${toString (cfg.agentUidBase + i - 1)} /var/log/tribuchet-agent-${toString i}.log
        '') agentIds}
      '';
      system.activationScripts.postActivation.text = ''
        /bin/launchctl kickstart -k system/${label} 2>/dev/null || true
      '';
    })
  ];
}
