# NixOS VM test: a real nix-daemon on `hub` routes a build through the
# external-builders feature to tribuchet, which dispatches it to `worker`
# over mTLS and unpacks the outputs back into the hub's store.
{
  tribuchet,
  nixosModule,
  # "builds", "nspawn" or "lifecycle": independent derivations
  # instead of one long serial run, and only nspawn seeds the ~900 MB
  # container closure into the VM stores.
  phase,
}:
{ pkgs, lib, ... }:
let
  # evaluated here so the container closure can be pre-seeded into both
  # VM stores; the hub re-evaluates the same expression at test time
  nspawn = import ./nspawn-container.nix { nixpkgs = pkgs.path; };
  syscallProbe = pkgs.runCommandCC "tt-syscall-probe" { } ''
    $CC -Wall -Werror -o $out ${./tests/syscalls.c}
  '';
  # the container closure and the stdenvNoCC that builds it stay out
  # of the other phases' VM stores
  nspawnPaths = lib.optionals (phase == "nspawn") [
    pkgs.stdenvNoCC
    nspawn.toplevel
  ];

in
{
  name = "tribuchet-${phase}";

  # Faster eval
  defaults.documentation.enable = false;

  # The e2e harness runs on the driver host and drives both VMs over the
  # vsock ssh backdoor, so independent subtests run concurrently.
  sshBackdoor.enable = true;
  # required by sshBackdoor (asserted in the test framework)
  defaults.virtualisation.qemu.enableSharedMemory = true;
  # Each harness command is an ssh session; keep sshd, logind and
  # PID 1 unit chatter (all at info) off the serial console but lift
  # our own units to notice so they stay visible.
  defaults.services.openssh.settings.LogLevel = "ERROR";
  defaults.services.journald.settings.Journal.MaxLevelConsole = lib.mkForce "notice";
  defaults.boot.kernelParams = [ "loglevel=4" ];
  # On both nodes: the worker's own nix-daemon builds the reference
  # that build_syscalls compares a build through tribuchet with.
  defaults.environment.etc."tt/syscalls.nix".text = ''
    { variant }:
    import ${./tests/syscalls.nix} {
      bash = "${pkgs.bash}";
      probe = "${syscallProbe}";
      inherit variant;
    }
  '';
  defaults.systemd.services =
    lib.genAttrs [ "tribuchet-hub" "tribuchet-worker" "nix-daemon" "tribuchet-agent@" ]
      (_: {
        serviceConfig.SyslogLevel = "notice";
      });

  nodes = {
    hub =
      {
        pkgs,
        nodes,
        ...
      }:
      {
        environment.systemPackages = [
          tribuchet
          pkgs.socat
        ];
        networking.firewall.allowedTCPPorts = [
          7437
          8765
          # listener for the fod-policy subtest; the worker's
          # fod-network rule denies it inside the sandbox
          8766
        ];
        virtualisation.writableStore = true;
        # container eval and closure streaming need room
        virtualisation.memorySize = 4096;
        virtualisation.diskSize = 4096;
        virtualisation.additionalPaths = [
          pkgs.bash
          pkgs.coreutils
        ]
        ++ nspawnPaths;

        nix.settings = {
          experimental-features = [
            "ca-derivations"
            "impure-derivations"
            "recursive-nix"
          ];
          # let the daemon accept uid-range builds; tribuchet's worker
          # provides the actual uid range
          system-features = [ "uid-range" ];
          substituters = lib.mkForce [ ];
          # dispatch several external builds at once so parallel subtests
          # actually overlap instead of queueing on the hub daemon
          max-jobs = 8;
        };

        # Test derivations are real files in nix/tests/ (single level
        # of quoting); the shims inject store paths and node addresses.
        environment.etc."tt/par.nix".text = ''
          import ${./tests/par.nix} { bash = "${pkgs.bash}"; }
        '';
        # references pkgs.path, which drags the full nixpkgs source
        # into the hub closure. Only the nspawn phase pays for it.
        environment.etc."tt/nspawn.nix" = lib.mkIf (phase == "nspawn") {
          text = ''
            import ${./nspawn-container.nix} { nixpkgs = ${pkgs.path}; }
          '';
        };
        environment.etc."tt/kvm.nix".text = ''
          import ${./tests/kvm.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/kvm-emulated.nix".text = ''
          import ${./tests/kvm.nix} {
            bash = "${pkgs.bash}";
            system = "aarch64-linux";
          }
        '';
        environment.etc."tt/uidrange.nix".text = ''
          import ${./tests/uidrange.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/singleuid.nix".text = ''
          import ${./tests/singleuid.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/passasfile.nix".text = ''
          import ${./tests/passasfile.nix} {
            bash = "${pkgs.bash}";
            coreutils = "${pkgs.coreutils}";
          }
        '';
        environment.etc."tt/restrictedperms.nix".text = ''
          import ${./tests/restrictedperms.nix} {
            bash = "${pkgs.bash}";
            coreutils = "${pkgs.coreutils}";
          }
        '';
        environment.etc."tt/fod.nix".text = ''
          import ${./tests/fod.nix} {
            bash = "${pkgs.bash}";
            hubIp = "${nodes.hub.networking.primaryIPAddress}";
          }
        '';
        environment.etc."tt/fod-policy.nix".text = ''
          import ${./tests/fod-policy.nix} {
            bash = "${pkgs.bash}";
            coreutils = "${pkgs.coreutils}";
            hubIp = "${nodes.hub.networking.primaryIPAddress}";
          }
        '';
        environment.etc."tt/fod-dns.nix".text = ''
          import ${./tests/fod-dns.nix} {
            bash = "${pkgs.bash}";
            host = "fod-dns.test";
          }
        '';
        environment.etc."tt/fod-hosts.nix".text = ''
          import ${./tests/fod-dns.nix} {
            bash = "${pkgs.bash}";
            host = "fod-hosts.test";
          }
        '';
        environment.etc."tt/logbomb.nix".text = ''
          import ${./tests/logbomb.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/memhog.nix".text = ''
          import ${./tests/memhog.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/drain.nix".text = ''
          import ${./tests/drain.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/reload.nix".text = ''
          import ${./tests/reload.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/cancel.nix".text = ''
          import ${./tests/cancel.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/stop.nix".text = ''
          import ${./tests/stop.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/slowlog.nix".text = ''
          import ${./tests/slowlog.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/refgraph.nix".text = ''
          import ${./tests/refgraph.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/structured.nix".text = ''
          import ${./tests/structured.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/ca.nix".text = ''
          import ${./tests/ca.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/impure.nix".text = ''
          import ${./tests/impure.nix} { bash = "${pkgs.bash}"; }
        '';
        environment.etc."tt/cross.nix".text = ''
          import ${./tests/cross.nix} {
            busybox = "${pkgs.pkgsCross.aarch64-multiplatform.pkgsStatic.busybox}";
          }
        '';
        environment.etc."tt/recursive.nix".text = ''
          import ${./tests/recursive.nix} {
            bash = "${pkgs.bash}";
            nix = "${pkgs.nixVersions.latest}";
          }
        '';

        imports = [ nixosModule ];
        services.tribuchet-hub = {
          enable = true;
          # keep the no-worker decline quick for the fallback subtest
          settings.worker-grace-secs = 2;
          externalBuilders = {
            enable = true;
            recursiveNix = true;
            systems = [
              "x86_64-linux"
              "aarch64-linux"
            ];
          };
          package = tribuchet;
        };
        # started by the test script once certificates exist
        systemd.sockets.tribuchet-hub.wantedBy = lib.mkForce [ ];
        systemd.services.tribuchet-hub.wantedBy = lib.mkForce [ ];
      };

    worker =
      { pkgs, nodes, ... }:
      {
        # Resolvable only via /etc/hosts; the FOD-via-files subtest
        # fetches the hub through this name.
        networking.hosts."${nodes.hub.networking.primaryIPAddress}" = [ "fod-hosts.test" ];
        environment.systemPackages = [
          tribuchet
          pkgs.python3
        ];
        # Resolver for the FOD-via-DNS subtest; presto-pasta forwards the
        # sandbox's queries here. The record is dropped into addn-hosts
        # at test time, once the hub IP is known.
        services.dnsmasq = {
          enable = true;
          resolveLocalQueries = false;
          settings = {
            no-resolv = true;
            addn-hosts = "/var/lib/dnsmasq-fod";
          };
        };
        systemd.tmpfiles.rules = [ "d /var/lib/dnsmasq-fod 0755 root root -" ];
        networking.nameservers = [ "127.0.0.1" ];
        # The reference of build_syscalls: Nix answers the three
        # listxattr calls ENOTSUP only since 2.35.
        nix.package = pkgs.nixVersions.latest;
        # Private store image instead of the shared host store, so input
        # paths the worker lacks really travel over the wire.
        virtualisation.useNixStoreImage = true;
        virtualisation.writableStore = true;
        # booting a NixOS container inside the sandbox needs room
        virtualisation.memorySize = 4096;
        # the memhog subtest relies on a plain memcg OOM kill
        boot.kernel.sysctl."vm.panic_on_oom" = lib.mkForce 0;
        virtualisation.diskSize = 4096;
        # agents = "auto": one agent per core
        virtualisation.cores = 2;
        virtualisation.additionalPaths = nspawnPaths;

        imports = [ nixosModule ];
        services.tribuchet-worker = {
          enable = true;
          package = tribuchet;
          keyFile = "/etc/tribuchet/tls/worker.key";
          settings = {
            hub = "https://hub:7437";
            cert = "/etc/tribuchet/tls/worker.crt";
            ca-cert = "/etc/tribuchet/tls/ca.crt";
            max-jobs = 2;
            max-log-size = 1048576;
            # 2 GiB, exceeded only by the memhog subtest
            build-memory-max-bytes = 2147483648;
            recursive-nix = true;
            # exercised by the fod-policy subtest
            fod-network.rules = [
              {
                action = "deny";
                proto = "tcp";
                ports = [ "8766" ];
              }
            ];
            emulate.aarch64-linux = "${pkgs.pkgsStatic.qemu-user}/bin/qemu-aarch64";
          };
        };
        # started by the test script once certificates exist
        systemd.services.tribuchet-worker.wantedBy = lib.mkForce [ ];
      };
  };

  testScript = ''
    start_all()
    hub.wait_for_unit("multi-user.target")
    worker.wait_for_unit("multi-user.target")

    with subtest("certificate authority"):
        hub.succeed("tribuchet ca init --dir /root/ca")
        hub.succeed("tribuchet ca issue hub --dir /root/ca")
        hub.succeed("tribuchet ca issue worker --dir /root/ca")
        hub.succeed("mkdir -p /etc/tribuchet/ca")
        hub.succeed("cp /root/ca/hub.crt /root/ca/hub.key /root/ca/ca.crt /etc/tribuchet/ca/")
        # certs are public, the key stays root-owned and reaches the
        # DynamicUser worker via LoadCredential (keyFile)
        worker.succeed("mkdir -p /etc/tribuchet/tls")
        for f in ["worker.crt", "worker.key", "ca.crt"]:
            pem = hub.succeed(f"cat /root/ca/{f}")
            worker.succeed(f"cat > /etc/tribuchet/tls/{f} << 'PEMEOF'\n{pem}PEMEOF")
        worker.succeed("chmod 600 /etc/tribuchet/tls/worker.key")

    with subtest("each agent's user unit"):
        # An agent starts after its user unit, a oneshot, has run.
        user_unit = "tribuchet-agent-user@1.service"
        for prop in ["Wants", "After"]:
            ordered = worker.succeed(f"systemctl show tribuchet-agent@1.service -P {prop}")
            assert user_unit in ordered.split(), prop
        assert worker.succeed(f"systemctl show {user_unit} -P Type") == "oneshot\n"
        # The unit writes userdb records that resolve by name and by id:
        # started here for agent 2, by its agent for agent 1.
        worker.succeed("systemctl start tribuchet-agent-user@2.service")
        users = worker.succeed(
            "id -un 1325400062; id -gn 1325400062; id -u tribuchet-agent-2;"
            " getent group tribuchet-agent-2 | cut -d: -f1,3"
        )
        assert users.split() == [
            "tribuchet-agent-2",
            "tribuchet-agent-2",
            "1325400062",
            "tribuchet-agent-2:1325400062",
        ], users

    with subtest("the worker refuses to start without its agents' users"):
        # on a first start too: agent 1's user unit runs before the check
        for prop in ["Wants", "After"]:
            ordered = worker.succeed(f"systemctl show tribuchet-worker.service -P {prop}")
            assert "tribuchet-agent-user@1.service" in ordered.split(), prop
        # and after user lookups are up
        after = worker.succeed("systemctl show tribuchet-worker.service -P After")
        assert "nss-user-lookup.target" in after.split(), after
        worker.succeed("systemctl start tribuchet-agent-user@1.service")
        worker.succeed("mv /run/userdb/tribuchet-agent-1.user /run/")
        worker.succeed("systemctl start --no-block tribuchet-worker")
        worker.wait_until_succeeds(
            "journalctl -u tribuchet-worker | grep -q 'not in passwd: .* systemd 249 or later with systemd (nss-systemd)'"
        )
        worker.succeed("systemctl stop tribuchet-worker")
        worker.succeed("mv /run/tribuchet-agent-1.user /run/userdb/")
        worker.succeed("systemctl reset-failed tribuchet-worker")

    with subtest("worker registers at hub over mTLS"):
        hub.succeed("systemctl start tribuchet-hub.socket")
        hub.succeed("systemctl start tribuchet-hub")
        worker.succeed("systemctl start tribuchet-worker")
        # The worker's first query starts each agent as its own user.
        worker.wait_until_succeeds(
            "test \"$(stat -c '%U %G %u %g' /var/lib/tribuchet/a1)\" = "
            "'tribuchet-agent-1 tribuchet-agent-1 1325400063 1325400063'"
        )
        # what DynamicUser implied for the agents and they keep
        confined = worker.succeed(
            "systemctl show tribuchet-agent@1.service -p PrivateTmp -p RemoveIPC"
            " -p ProtectSystem -p ProtectHome -p NoNewPrivileges"
        )
        assert sorted(confined.split()) == [
            "NoNewPrivileges=yes",
            "PrivateTmp=yes",
            "ProtectHome=read-only",
            "ProtectSystem=strict",
            "RemoveIPC=yes",
        ], confined
        # the user unit ran once and is not run again for every build
        worker.succeed(f"systemctl is-active {user_unit}")
        # agents = "auto": the generator made one agent socket per core
        worker.succeed("systemctl is-active tribuchet-agent@1.socket tribuchet-agent@2.socket")
        worker.fail("systemctl is-active tribuchet-agent@3.socket")
        hub.wait_until_succeeds(
            "journalctl -u tribuchet-hub | grep -q 'worker registered'"
        )
        # The startup sweep activates every agent. Idle ones exit again so
        # they do not pin the binary they were started with.
        worker.wait_until_succeeds(
            "test $(systemctl list-units --state=active --no-legend 'tribuchet-agent@*.service' | wc -l) = 0",
            timeout=30,
        )

    with subtest("worker sshd reachable for the harness backdoor"):
        hub.wait_for_unit("sshd.service")
        worker.wait_for_unit("sshd.service")

    # Hand off to the Rust e2e harness. It runs on the driver host and drives
    # both VMs over the vsock ssh backdoor, so independent subtests overlap.
    import os, subprocess

    e2e_env = dict(os.environ)
    e2e_env.update({
        "TT_SSH": "${pkgs.openssh}/bin/ssh",
        "TT_SSH_CONFIG": "${pkgs.systemd}/lib/systemd/ssh_config.d/20-systemd-ssh-proxy.conf",
        "TT_HUB_SOCK": str(hub.vsock_host),
        "TT_WORKER_SOCK": str(worker.vsock_host),
        "TT_BASH": "${pkgs.bash}",
    })
    e2e = "${tribuchet.e2eTests}/bin/tribuchet-e2e"

  ''
  + lib.optionalString (phase == "builds") ''
    with subtest("a running build outlives a stop of its agent's user unit"):
        hub.succeed(
            "systemd-run --unit=userunitbuild bash -lc "
            "'nix-build /etc/tt/drain.nix --no-out-link && touch /tmp/userunit.ok'"
        )
        # the builder's own process, and the agent whose cgroup holds it
        agent = worker.wait_until_succeeds(
            "grep -o 'tribuchet-agent@[0-9]*' /proc/$(pgrep -f 'SECONDS -lt 2[0]' | head -n1)/cgroup | head -n1"
        ).strip()
        stopped = worker.execute(f"systemctl stop {agent.replace('agent@', 'agent-user@')}.service")[0]
        active = worker.execute(f"systemctl is-active {agent}.service")[0]
        hub.wait_until_fails("systemctl is-active userunitbuild.service")
        hub.succeed("test -e /tmp/userunit.ok")
        assert (stopped, active) == (0, 0), (stopped, active)

    # Independent builds, multi-threaded. The worker/hub max-jobs
    # queues bound real build concurrency. test-threads only caps ssh
    # sessions. build_nspawn runs in the nspawn phase.
    with subtest("parallel builds"):
        subprocess.run(
            [e2e, "build_", "--skip", "build_nspawn",
             "--nocapture", "--test-threads=8"],
            env=e2e_env, check=True,
        )
  ''
  + lib.optionalString (phase == "nspawn") ''
    with subtest("NixOS container build"):
        subprocess.run(
            [e2e, "build_nspawn", "--nocapture"],
            env=e2e_env, check=True,
        )
  ''
  + lib.optionalString (phase == "lifecycle") ''
    # The stateful daemon-lifecycle sequence, serial and in order. It
    # restarts/reloads/stops the daemons, so it gets its own VMs.
    with subtest("daemon lifecycle"):
        subprocess.run(
            [e2e, "lifecycle", "--nocapture", "--test-threads=1"],
            env=e2e_env, check=True,
        )
  '';
}
