# Evaluation check of services.tribuchet-worker.handoffSocket: worker.toml
# and attach get the socket, the worker unit its directory and group, and
# a socket outside /run/ or a group without a fixed gid is refused.
{
  pkgs,
  nixpkgs,
  nixosModule,
}:
let
  inherit (pkgs) lib;
  system =
    extra:
    (nixpkgs.lib.nixosSystem {
      modules = [
        nixosModule
        {
          nixpkgs.hostPlatform = "x86_64-linux";
          system.stateVersion = "25.11";
          # only paths of the package are read, nothing of it is built
          services.tribuchet-hub = {
            enable = true;
            package = pkgs.emptyDirectory;
            # attach-program in hub.toml names the attach wrapper
            externalBuilders = {
              enable = true;
              dynamic = true;
            };
          };
          services.tribuchet-worker = {
            enable = true;
            package = pkgs.emptyDirectory;
            settings.hub = "https://hub.example.org:7437";
          };
        }
        extra
      ];
    }).config;
  # the handoff socket's failed assertions; a message is read only once its
  # assertion failed, as NixOS does
  failed =
    config:
    lib.filter (lib.hasInfix "handoff") (
      map (a: a.message) (lib.filter (a: !a.assertion) config.assertions)
    );
  good = system { services.tribuchet-worker.handoffSocket = "/run/tribuchet-worker/handoff.sock"; };
  bad = system {
    users.groups.tt = { };
    services.tribuchet-hub.socketGroup = "tt";
    services.tribuchet-worker.handoffSocket = "/var/lib/handoff.sock";
  };
  unset = system { };
  shared = system { services.tribuchet-worker.handoffSocket = "/run/tribuchet/handoff.sock"; };
  doubled = system { services.tribuchet-worker.handoffSocket = "/run/tribuchet//handoff.sock"; };
  dotted = system { services.tribuchet-worker.handoffSocket = "/run/tribuchet/./handoff.sock"; };
  unit = good.systemd.services.tribuchet-worker.serviceConfig;
  unsetUnit = unset.systemd.services.tribuchet-worker.serviceConfig;
in
pkgs.runCommand "tribuchet-handoff-module"
  {
    worker = good.environment.etc."tribuchet/worker.toml".source;
    attach = good.services.tribuchet-hub.settings.nix-config.attach-program;
    gid = toString good.users.groups.nixbld.gid;
    runtimeDirectory = unit.RuntimeDirectory or "";
    runtimeDirectoryMode = unit.RuntimeDirectoryMode or "";
    groups = toString (unit.SupplementaryGroups or [ ]);
    goodFailed = toString (failed good);
    badFailed = toString (failed bad);
    sharedFailed = toString (failed shared);
    doubledFailed = toString (failed doubled);
    dottedFailed = toString (failed dotted);
    # without the option: nothing of it in worker.toml, attach or the unit
    unsetWorker = unset.environment.etc."tribuchet/worker.toml".source;
    unsetAttach = unset.services.tribuchet-hub.settings.nix-config.attach-program;
    unsetUnit = toString (
      lib.attrNames (
        lib.filterAttrs (
          n: _:
          lib.elem n [
            "RuntimeDirectory"
            "RuntimeDirectoryMode"
            "SupplementaryGroups"
          ]
        ) unsetUnit
      )
    );
    unsetFailed = toString (failed unset);
  }
  ''
    fail() {
      echo "FAIL: $1"
      exit 1
    }
    grep -Fqx 'handoff-socket = "/run/tribuchet-worker/handoff.sock"' $worker || fail "worker.toml has no handoff-socket"
    grep -Fqx "handoff-gid = $gid" $worker || fail "worker.toml has no handoff-gid $gid"
    grep -Fq -- '--handoff-socket /run/tribuchet-worker/handoff.sock' $attach || fail "attach has no --handoff-socket"
    [ "$runtimeDirectory" = tribuchet-worker ] || fail "RuntimeDirectory is '$runtimeDirectory'"
    [ "$runtimeDirectoryMode" = 0755 ] || fail "RuntimeDirectoryMode is '$runtimeDirectoryMode'"
    [ "$groups" = nixbld ] || fail "SupplementaryGroups is '$groups'"
    [ -z "$goodFailed" ] || fail "a socket under /run/ is refused: $goodFailed"
    case "$badFailed" in *"must be under /run/"*) ;; *) fail "a socket outside /run/ is not refused" ;; esac
    case "$badFailed" in *"needs a fixed gid"*) ;; *) fail "a group without a fixed gid is not refused" ;; esac
    case "$sharedFailed" in *"the hub's RuntimeDirectory /run/tribuchet"*) ;; *) fail "a socket in the hub's RuntimeDirectory is not refused" ;; esac
    case "$doubledFailed" in *"handoffSocket /run/tribuchet//handoff.sock must be in normal form"*) ;; *) fail "a socket path with // is not refused" ;; esac
    case "$dottedFailed" in *"handoffSocket /run/tribuchet/./handoff.sock must be in normal form"*) ;; *) fail "a socket path with /./ is not refused" ;; esac
    ! grep -q handoff $unsetWorker || fail "worker.toml names handoff without the option"
    ! grep -q handoff $unsetAttach || fail "attach names handoff without the option"
    [ -z "$unsetUnit" ] || fail "the worker unit sets $unsetUnit without the option"
    [ -z "$unsetFailed" ] || fail "a handoff assertion fails without the option: $unsetFailed"
    touch $out
  ''
