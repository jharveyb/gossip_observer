{
  description = "gossip_observer dev environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  # x86_64-linux only: .cargo/config.toml hard-codes target-cpu=x86-64-v3, and
  # the pinned service binaries below are linux/amd64 artifacts.
  outputs = { self, nixpkgs, rust-overlay }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs {
        inherit system;
        overlays = [ rust-overlay.overlays.default ];
      };

      # Honors rust-toolchain.toml (channel 1.95.0, default profile), so the
      # toolchain pin has a single source of truth shared with rustup users.
      rustToolchain = pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;

      # The integration test asserts garage v2.3.0 exactly
      # (integration_tests/tests/controller_collector.rs). This is the same
      # static musl artifact infra/ansible/tasks/garage.yml deploys.
      garage-bin = pkgs.stdenvNoCC.mkDerivation rec {
        pname = "garage-bin";
        version = "2.3.0";
        src = pkgs.fetchurl {
          url = "https://garagehq.deuxfleurs.fr/_releases/v${version}/x86_64-unknown-linux-musl/garage";
          hash = "sha256-+Y0xeUK7NBFRondRYgFrtQz4a4ZdAQjeA+tdsW4hIM0=";
        };
        dontUnpack = true;
        installPhase = "install -Dm755 $src $out/bin/garage";
      };

      # Matches the production pin (nats_version in
      # infra/ansible/inventory/group_vars/all.yml); same release artifact as
      # infra/ansible/tasks/nats.yml. Static Go binary, no patching needed.
      nats-server-bin = pkgs.stdenvNoCC.mkDerivation rec {
        pname = "nats-server-bin";
        version = "2.12.14";
        src = pkgs.fetchurl {
          url = "https://github.com/nats-io/nats-server/releases/download/v${version}/nats-server-v${version}-linux-amd64.tar.gz";
          hash = "sha256-hOclH2p0XllQua3yFZY4op+/3OwEDBNnSyNio0RrTqo=";
        };
        installPhase = "install -Dm755 nats-server $out/bin/nats-server";
      };

      # MCP server behind the `bkb` registration (Bitcoin Knowledge Base —
      # CLAUDE.md's BOLT/BIP lookup tools). Pinned to the same rev as the
      # laptop's `cargo install` (see ~/.cargo/.crates.toml).
      bkb-mcp = pkgs.rustPlatform.buildRustPackage {
        pname = "bkb-mcp";
        version = "0.1.0";
        src = pkgs.fetchFromGitHub {
          owner = "tnull";
          repo = "bitcoin-knowledge-base";
          rev = "3d917d6aa61d8ea5bfab0f3dadfc9a1173bd8b85";
          hash = "sha256-rRwo+wWksq7mTcbo6EoTzcb3+vE8wU7Bj0cmiWO95I0=";
        };
        cargoHash = "sha256-4kUq0LZjrVQrUIzAmvJpxNJkxjeP6puvSZL1xZU0tPc=";
        nativeBuildInputs = [ pkgs.pkg-config ];
        buildInputs = [ pkgs.openssl ];
      };

      # For analysis scripts with deps that uv cannot provide: graph-tool is
      # not pip-installable (query_results/channel_graph_analysis_graphtool.py).
      # The uv-managed venvs in analysis/ and query_results/ are unaffected.
      analysisPython = pkgs.python3.withPackages (ps: [
        ps.graph-tool
        ps.scikit-learn
      ]);

      # ansible-core in a Python env that also has the community.proxmox
      # module deps (proxmoxer, requests): proxmox_provision.yml runs those
      # modules on localhost with ansible_playbook_python, so they must import
      # from the same interpreter that runs ansible. Only the ansible* bins are
      # exposed: the env's own python3 would otherwise shadow analysisPython's.
      ansibleEnv =
        let
          env = pkgs.python3.withPackages (ps: [
            ps.ansible-core
            ps.proxmoxer
            ps.requests
          ]);
        in
        pkgs.runCommand "ansible-core-with-proxmoxer" { } ''
          mkdir -p $out/bin
          for b in ${env}/bin/ansible*; do ln -s "$b" "$out/bin/"; done
        '';

      # Chromium + its headless shell (headless launches need the latter) and
      # Firefox, for check_report. The default bundle also builds WebKit,
      # which fails to link (libmanette) at the current nixpkgs pin.
      playwrightBrowsers = pkgs.playwright-driver.browsers.override {
        withFirefox = true;
        withWebkit = false;
        withFfmpeg = false;
        withChromiumHeadlessShell = true;
      };
      playwrightFonts = pkgs.makeFontsConf { fontDirectories = [ pkgs.dejavu_fonts pkgs.inter ]; };
    in
    {
      packages.${system} = { inherit garage-bin nats-server-bin bkb-mcp; };

      devShells.${system}.default = pkgs.mkShell {
        packages = with pkgs; [
          rustToolchain
          mold

          # Build-time native deps: observer_common/build.rs needs protoc on
          # every build; DuckDB/zstd/sqlite are bundled C/C++ sources.
          protobuf
          pkg-config
          openssl
          cmake

          # Workspace tooling
          just
          sqlx-cli
          taplo
          git-cliff
          bkb-mcp # MCP server for the `bkb` BOLT/BIP lookup tools (CLAUDE.md)

          # Integration test service binaries (also exported as *_EXE below)
          bitcoind
          garage-bin
          nats-server-bin

          # Deploy (infra/ansible/). ansible-core, matching the controller's
          # core 2.21, plus proxmoxer (see ansibleEnv); collections come via
          # ANSIBLE_COLLECTIONS_PATH below.
          ansibleEnv
          ansible-lint

          # Ops / analysis CLIs
          duckdb
          postgresql_18 # matches the prod pin (client tools: psql, pg_dump, ...)
          rclone
          grpcurl
          jq
          rsync
          zstd
          wireshark-cli # capinfos, for scripts/pull_pcaps.sh

          # Python: uv drives analysis/ and query_results/ (uv.lock each)
          uv
          analysisPython

          # misc Rust CLIs
          cargo-sweep
          ripgrep
          tealdeer
          dust
          difftastic
          hyperfine
          samply
          tokio-console
          lazygit
        ];

        env = {
          # Test harness overrides (integration_tests); PATH lookup would also
          # work, but explicit paths survive PATH edits inside the shell.
          BITCOIND_EXE = "${pkgs.bitcoind}/bin/bitcoind";
          NATS_SERVER_EXE = "${nats-server-bin}/bin/nats-server";
          GARAGE_EXE = "${garage-bin}/bin/garage";
          # justfile sets this too; exported here so bare cargo builds outside
          # just don't try to reach a database.
          SQLX_OFFLINE = "true";
          # The playbooks use ansible.utils (ipaddr), community.general (ufw)
          # and community.proxmox (proxmox_provision.yml). The `ansible` community package bundles both; pointing core
          # at its collection tree beats `ansible-galaxy install` into ~/.ansible,
          # and ansible-lint resolves modules through the same path.
          ANSIBLE_COLLECTIONS_PATH = "${pkgs.python3Packages.ansible}/${pkgs.python3.sitePackages}";
          # uv's venvs (analysis/, query_results/) must not run on the Nix
          # python: it does not search the host's /usr/lib, so manylinux wheels
          # (duckdb, polars, vl-convert, numpy) fail with "libstdc++.so.6:
          # cannot open shared object file". uv's own python builds load the
          # host libs. A shell-wide LD_LIBRARY_PATH was the previous fix, but
          # it breaks host binaries built against an older glibc (system nix:
          # "GLIBC_2.38 not found").
          UV_PYTHON_PREFERENCE = "only-managed";
          # Headless Chromium for analysis/ (gossip_metrics report checks).
          # The pip `playwright` in analysis/pyproject.toml is pinned to
          # pkgs.playwright-driver.version: each release expects one browser
          # revision, and a mismatch fails at launch with "Executable doesn't
          # exist". Bump both together.
          PLAYWRIGHT_BROWSERS_PATH = "${playwrightBrowsers}";
          PLAYWRIGHT_SKIP_VALIDATE_HOST_REQUIREMENTS = "true";
          # The devbox has no system fonts: without this Chromium lays out
          # text with zero size and screenshots come out blank.
          FONTCONFIG_FILE = "${playwrightFonts}";
        };

        # The python packages above (ansible, analysisPython) put ~100 python3.14
        # site-packages on PYTHONPATH via the mkShell setup hook. Their binaries
        # are wrapped and don't need it, but it leaks into uv venvs, where e.g.
        # analysisPython's numpy shadows the venv's ("No module named
        # 'numpy._core._multiarray_umath'" on a 3.12 venv). Without it, the
        # bare python3 that ansible propagates (ahead of analysisPython on PATH)
        # no longer sees graph-tool, so put analysisPython first.
        shellHook = ''
          unset PYTHONPATH
          export PATH="${analysisPython}/bin:$PATH"
        '';
      };
    };
}
