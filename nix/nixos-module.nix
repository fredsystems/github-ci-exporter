{ self }:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.github-ci-exporter;
  inherit (lib)
    mkEnableOption
    mkIf
    mkOption
    types
    ;

  settings = {
    inherit (cfg)
      orgs
      denylist
      listen
      interval
      ;
    ignore_pulls = cfg.ignorePulls;
    skip_repos_without_workflows = cfg.skipReposWithoutWorkflows;
    state_dir = "/var/lib/github-ci-exporter";
    flake_repos = cfg.flakeRepos;
    flake_interval = cfg.flakeInterval;
    nixos_prometheus_url = cfg.nixosPrometheusUrl;
    release_branch_repos = cfg.releaseBranchRepos;
  }
  // lib.optionalAttrs (cfg.maxRepoAge != null) { max_repo_age = cfg.maxRepoAge; };

  # systemd places each LoadCredential at a fixed path under the unit's
  # credentials directory. The TOML is a store path written before the unit
  # starts, so it cannot use `%d`; the literal path is what `%d` expands to.
  credentialPath = name: "/run/credentials/github-ci-exporter.service/${name}";
  dispatchCredential = owner: "dispatch-${owner}";

  sched = cfg.scheduler;

  # Dispatch tokens only matter when the scheduler can dispatch. Left in the
  # unit while it is off, a removed secret would make LoadCredential fail and
  # take the read-only collector down with it.
  dispatchTokens = lib.optionalAttrs (sched.mode != "off") sched.tokenFiles;

  jobSettings =
    job:
    {
      inherit (job)
        name
        repos
        exclude
        workflow
        cron
        inputs
        after
        ;
      settle_pr_prefix = job.settlePrPrefix;
      adopt_scheduled_runs = job.adoptScheduledRuns;
    }
    // lib.optionalAttrs (job.ref != null) { inherit (job) ref; }
    // lib.optionalAttrs (job.maxWait != null) { max_wait = job.maxWait; };

  schedulerSettings = {
    inherit (sched) mode tick;
    token_files = lib.mapAttrs (owner: _: credentialPath (dispatchCredential owner)) dispatchTokens;
    max_in_flight_per_owner = sched.maxInFlightPerOwner;
    max_attempts = sched.maxAttempts;
    retry_backoff = sched.retryBackoff;
    queued_timeout = sched.queuedTimeout;
    catch_up = sched.catchUp;
    max_wait = sched.maxWait;
    jobs = map jobSettings sched.jobs;
  };

  configFile = (pkgs.formats.toml { }).generate "github-ci-exporter.toml" (
    settings // { scheduler = schedulerSettings; }
  );

  jobModule = {
    options = {
      name = mkOption {
        type = types.str;
        description = "Unique job name; what `after` refers to.";
      };
      repos = mkOption {
        type = types.listOf types.str;
        example = [
          "fredsystems/nixos"
          "sdr-enthusiasts/*"
        ];
        description = ''
          `owner/name`, or `owner/*` for every unarchived repository of that
          owner whose default branch has the workflow file. An `owner/*`
          entry skips any repository another job names explicitly for the
          same workflow, and the owner must be listed in `orgs`.
        '';
      };
      exclude = mkOption {
        type = types.listOf types.str;
        default = [ ];
        description = "`owner/name` entries removed from an `owner/*` expansion.";
      };
      workflow = mkOption {
        type = types.str;
        example = "update-flakes.yaml";
        description = "The workflow file name under `.github/workflows/`.";
      };
      cron = mkOption {
        type = types.str;
        example = "0 12 L * *";
        description = ''
          5-field cron, in UTC. `L` in the day-of-month field means the last
          day of the month, which GitHub's own `schedule:` does not support.
        '';
      };
      inputs = mkOption {
        type = types.attrsOf types.str;
        default = { };
        example = {
          target = "auto";
        };
        description = "`workflow_dispatch` inputs, sent as strings.";
      };
      ref = mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "Branch or tag to run against. Null for the default branch.";
      };
      after = mkOption {
        type = types.listOf types.str;
        default = [ ];
        description = ''
          Jobs that must have finished -- and whose update pull requests must
          have merged -- before this one starts.
        '';
      };
      maxWait = mkOption {
        type = types.nullOr types.str;
        default = null;
        description = "How long to wait on `after` before starting anyway. Null uses `scheduler.maxWait`.";
      };
      settlePrPrefix = mkOption {
        type = types.str;
        default = "update-";
        description = ''
          Open pull requests on a head branch with this prefix, updated since
          this job last started, hold back the jobs that run `after` it. Empty
          disables the check.
        '';
      };
      adoptScheduledRuns = mkOption {
        type = types.bool;
        default = false;
        description = ''
          Whether GitHub's own scheduled run of the workflow may stand in for a
          dispatch while the file still has its `schedule:` block. Off by
          default: a scheduled run gets no `inputs` context, and a workflow can
          branch on `github.event_name` or `github.event.schedule`, so the two
          are only equivalent when the workflow says so.
        '';
      };
    };
  };
in
{
  options.services.github-ci-exporter = {
    enable = mkEnableOption "the GitHub CI Prometheus exporter";

    package = mkOption {
      type = types.package;
      default = self.packages.${pkgs.stdenv.hostPlatform.system}.github-ci-exporter;
      defaultText = lib.literalMD "the flake's `github-ci-exporter` package";
      description = "Package providing the exporter binary.";
    };

    orgs = mkOption {
      type = types.listOf types.str;
      default = [ ];
      example = [
        "sdr-enthusiasts"
        "fredsystems"
        "fredclausen"
      ];
      description = ''
        GitHub repository owners to monitor. Each entry may be an
        organisation *or* a personal account; discovery resolves both
        through GraphQL's `RepositoryOwner` interface.

        The option keeps the name `orgs` because it is also the `org`
        metric label, which appears in every dashboard panel and alert
        rule. Read it as "owners".

        Note that a personal account's private repositories are only
        discovered if the token can see them, and that forks are more
        common on a personal account than in an organisation. Most forks
        self-filter as `no_workflows`; one with workflows still enabled
        needs a `denylist` entry.
      '';
    };

    denylist = mkOption {
      type = types.listOf types.str;
      default = [ ];
      example = [ "sdr-enthusiasts/sdr-enthusiast-website" ];
      description = ''
        Repositories to exclude, as `owner/name`. Applied on top of the
        automatic filters, which already drop archived repositories and
        repositories with no workflow files.
      '';
    };

    ignorePulls = mkOption {
      type = types.listOf types.str;
      default = [ ];
      example = [ "sdr-enthusiasts/docker-vesselalert#32" ];
      description = ''
        Individual pull requests to suppress, as `owner/name#number`.

        For a pull request that is genuinely stuck and genuinely not
        actionable: one opened against a repository you do not own, which the
        maintainer has not engaged with and which is not yours to close or
        convert to a draft. Nothing the exporter can measure distinguishes
        that from a pull request worth chasing, so it has to be declared.

        Suppressed pull requests are dropped from the per-PR series
        (`github_pull_needs_attention`, `github_pull_ready_to_merge`,
        `github_pull_created_timestamp_seconds`), so no alert can fire on
        them. They still count towards `github_repo_pulls_open`, and the
        number suppressed per repository is published as
        `github_repo_pulls_ignored` so the difference is explainable.

        Prefer this over adding the repository to `denylist`, which would also
        hide its CI state and every future pull request on it.

        A malformed entry is a startup error rather than a filter that
        silently never matches.
      '';
    };

    listen = mkOption {
      type = types.str;
      default = "127.0.0.1:9418";
      description = ''
        Address the `/metrics` endpoint binds to. Defaults to loopback; the
        exporter holds a GitHub token and should not be reachable off-host
        without a deliberate decision.
      '';
    };

    interval = mkOption {
      type = types.str;
      default = "5m";
      description = ''
        Poll interval. Must be at least 60s; the exporter refuses to start
        below that to stay within the API rate limits.
      '';
    };

    maxRepoAge = mkOption {
      type = types.nullOr types.str;
      default = null;
      example = "365d";
      description = ''
        Skip repositories with no push within this window. Null monitors
        every repository regardless of age.
      '';
    };

    skipReposWithoutWorkflows = mkOption {
      type = types.bool;
      default = true;
      description = ''
        Drop repositories that define no workflow files. These are
        content-hosting repositories with no CI signal to report.
      '';
    };

    flakeRepos = mkOption {
      type = types.listOf types.str;
      default = [ ];
      example = [ "fredsystems/nixos" ];
      description = ''
        Repositories whose flake inputs are tracked, as `owner/name`. Each
        entry's `flake.lock` is read from its default branch through the
        same `ETag` cache the rest of the exporter uses.

        Empty by default: flake tracking is opt-in per repository rather than
        inferred from `orgs`, since most monitored repositories are not
        flakes at all.
      '';
    };

    flakeInterval = mkOption {
      type = types.str;
      default = "1h";
      description = ''
        How often to run the flake-lock pass. Independent of `interval`,
        and on a much longer default cadence: `flake.lock` changes on the
        order of days to weeks, so tying it to the CI poll interval would
        spend most of that budget re-fetching a file that has not moved.
        Must be at least 15 minutes.
      '';
    };

    nixosPrometheusUrl = mkOption {
      type = types.str;
      default = "https://prometheus.nixos.org";
      description = ''
        Base URL for NixOS channel status (`channel_revision`,
        `channel_update_time`, `hydra_job_failed`), queried once per flake
        pass for the channels any tracked input references. Published
        unprefixed as `nixos_channel_*`, alongside the exporter's own
        `github_`-prefixed metrics.
      '';
    };

    releaseBranchRepos = mkOption {
      type = types.listOf types.str;
      default = [
        "nix-community/home-manager"
        "catppuccin/nix"
      ];
      example = [
        "nix-community/home-manager"
        "catppuccin/nix"
      ];
      description = ''
        Repositories, as `owner/name`, that cut a `release-YY.MM` branch in
        lockstep with the matching NixOS release. A tracked branch node
        locked to exactly that ref shape on a listed repository gets
        `channel = "nixos-<major>.<minor>"`, the same as a `nixos/nixpkgs`
        channel branch or a `channels.nixos.org` tarball node, which feeds it
        into the same `nixos_channel_*` series (and therefore the same
        EOL/superseded alerting) even though the repository is not
        `nixos/nixpkgs` itself.

        This assumes the listed repository's `release-YY.MM` branch genuinely
        shares that NixOS release's lifecycle -- the default entries
        (`home-manager`, `catppuccin/nix`) are both known to cut theirs that
        way. Matching is case-insensitive on `owner/name`. Does not apply to
        `nixos/nixpkgs` itself, whose own `release-*` branches (if any
        existed) are not channels.
      '';
    };

    tokenFile = mkOption {
      type = types.path;
      example = "/run/secrets/github_exporter_token";
      description = ''
        File containing a GitHub token. A fine-grained, read-only PAT with
        Metadata, Issues, Pull requests, and Actions read access is
        sufficient.
      '';
    };

    openFirewall = mkOption {
      type = types.bool;
      default = false;
      description = "Open the exporter's listen port in the firewall.";
    };

    scheduler = {
      mode = mkOption {
        type = types.enum [
          "off"
          "dry-run"
          "live"
        ];
        default = "off";
        description = ''
          `dry-run` makes every scheduling decision and publishes it, but
          dispatches nothing -- it watches the run GitHub's own `schedule:`
          produces instead, so the two can be compared. A manual fire
          (`POST /scheduler/fire/<job>/<owner>/<repo>`) still dispatches for
          real. `live` dispatches.
        '';
      };

      tokenFiles = mkOption {
        type = types.attrsOf types.path;
        default = { };
        example = lib.literalExpression ''
          {
            fredsystems = config.sops.secrets."github/dispatch_fredsystems".path;
            sdr-enthusiasts = config.sops.secrets."github/dispatch_sdre".path;
          }
        '';
        description = ''
          A token per repository owner the scheduler dispatches in. A
          fine-grained PAT scoped to that owner with Actions read and write,
          Contents read, Pull requests read, and Metadata read is sufficient.
          Each is delivered through `LoadCredential`, like `tokenFile`.
        '';
      };

      maxInFlightPerOwner = mkOption {
        type = types.ints.positive;
        default = 5;
        description = "Dispatched runs allowed in flight at once, per owner.";
      };

      maxAttempts = mkOption {
        type = types.ints.positive;
        default = 3;
        description = "Attempts per occurrence for failures that are GitHub's, the first included.";
      };

      retryBackoff = mkOption {
        type = types.str;
        default = "5m";
        description = "Delay before attempt n+1 is n times this.";
      };

      queuedTimeout = mkOption {
        type = types.str;
        default = "45m";
        description = "A dispatched run still queued after this is cancelled and redispatched.";
      };

      catchUp = mkOption {
        type = types.str;
        default = "6h";
        description = ''
          How late a missed occurrence may still be fired, capped per job at
          its own interval. Older ones are recorded as missed.
        '';
      };

      maxWait = mkOption {
        type = types.str;
        default = "6h";
        description = "Default for each job's `maxWait`.";
      };

      tick = mkOption {
        type = types.str;
        default = "1m";
        description = "How often the scheduler wakes, and polls in-flight runs.";
      };

      jobs = mkOption {
        type = types.listOf (types.submodule jobModule);
        default = [ ];
        description = "The scheduled jobs.";
      };
    };
  };

  config = mkIf cfg.enable {
    assertions = [
      {
        assertion = cfg.orgs != [ ];
        message = "services.github-ci-exporter.orgs must list at least one owner.";
      }
    ];

    systemd.services.github-ci-exporter = {
      description = "GitHub CI Prometheus exporter";
      wantedBy = [ "multi-user.target" ];
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];

      serviceConfig = {
        ExecStart = "${lib.getExe cfg.package} --config ${configFile}";
        Restart = "on-failure";
        RestartSec = "30s";

        DynamicUser = true;
        StateDirectory = "github-ci-exporter";
        # The token is read via LoadCredential rather than a bind mount so it
        # works with DynamicUser, which has no stable uid to chown to.
        LoadCredential = [
          "token:${cfg.tokenFile}"
        ]
        ++ lib.mapAttrsToList (owner: path: "${dispatchCredential owner}:${path}") dispatchTokens;

        # Hardening. The exporter makes outbound HTTPS calls and writes only
        # its own state directory.
        AmbientCapabilities = [ ];
        CapabilityBoundingSet = [ ];
        DevicePolicy = "closed";
        LockPersonality = true;
        MemoryDenyWriteExecute = true;
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectClock = true;
        ProtectControlGroups = true;
        ProtectHome = true;
        ProtectHostname = true;
        ProtectKernelLogs = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        ProtectProc = "invisible";
        ProtectSystem = "strict";
        RemoveIPC = true;
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
        ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        SystemCallArchitectures = "native";
        SystemCallFilter = [
          "@system-service"
          "~@privileged"
          "~@resources"
        ];
        UMask = "0077";
      };

      environment = {
        GHCI_TOKEN_FILE = "%d/token";
        GHCI_LOG = "github_ci_exporter=info,warn";
      };
    };

    networking.firewall.allowedTCPPorts = mkIf cfg.openFirewall [
      (lib.toInt (lib.last (lib.splitString ":" cfg.listen)))
    ];
  };
}
