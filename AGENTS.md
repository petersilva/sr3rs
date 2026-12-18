# AGENTS.md

Rust re-implementation of Sarracenia v3 (`sr3`). The Python package is the reference
implementation: when in doubt, match its config semantics, message formats, and log/output
behavior. A sibling checkout usually exists at `~/Sarracenia/sr3`.

## Commands

- Build: `cargo build --workspace`
- Install binaries to `~/.cargo/bin`: `cargo install --path .`
- Install UI binary: `cargo install --path crates/sr3rs-ui --bin sr3rs_ui`
- Unit tests: `cargo test --workspace --lib` (no broker/services needed)
- Single test: `cargo test -p sr3rs --lib <name-substring>` or
  `cargo test -p sr3rs-core --lib <name-substring>` or
  `cargo test -p sr3rs-ui --lib <name-substring>`
- Native GUI: `cargo run -p sr3rs-ui --bin sr3rs_ui` (or installed `sr3rs_ui`)
- Web UI (WASM): `trunk build` from the workspace root; native placeholder:
  `cargo run -p sr3rs-ui --bin sr3rs_webui`

`.cargo/config.toml` sets `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`; keep it when building
the Python plugin wrapper against newer interpreters.

## Layout / entrypoints

- `src/main.rs` — `sr3rs` CLI, all subcommands (`foreground`, `start`, `status`, `declare`,
  `convert`, `view`, `webui`, ...). Global flags such as `--configDir` and
  `--dangerWillRobinson` precede the subcommand: `sr3rs --wololo convert post/f61.conf`.
- `src/bin/sr3rs_post.rs` — standalone flow-based poster (used by flow tests as `sr3rs_post`).
- `crates/sr3rs-post/` — posting-only C ABI library and public C header.
- `crates/sr3rs-ui/` — UI library, `sr3rs_ui` native app, and `sr3rs_webui` browser entrypoint.
- `crates/sr3rs-core/src/config.rs` + `crates/sr3rs-core/src/config/` — shared option parsing,
  defaults, variable expansion, v2→v3 converter.
- `crates/sr3rs-core/` — shared configuration, message, metadata, broker, transport, and posting
  primitives used by the deployable crates.
- `src/flow.rs` + `src/flow/` — flow engine and components (`subscribe`, `sender`, `flowcb/` plugins).
- `crates/sr3rs-core/src/moth/` — AMQP 0.9.1 / MQTT clients; `src/transfer/` — file/sftp/ftp/http transfer.
- Component is inferred from the config's directory name (`post`, `cpost`, `subscribe`, `poll`,
  `sender`, `watch`, `winnow`, `shovel`, ...), not from a CLI flag.

Most native application modules are `#[cfg(not(target_arch = "wasm32"))]`. The shared-core modules
`message`, `postformat`, `identity`, and `filemetadata`, plus the UI, are the wasm-facing surface.

## GUI-only change boundary

When a request is for GUI/UI work, assume it is presentation-only unless the user explicitly
authorizes runtime behavior changes.

- Keep GUI changes in `crates/sr3rs-ui/`, UI-specific tests,
  and UI-only dependencies/documentation as needed.
- Treat config parsing/defaults/finalization and flow, message, broker, transfer, and CLI behavior as
  read-only during GUI work. In particular, do not change the runtime meaning of config options such
  as `path` or `directory` just to expose them in the UI.
- Build UI-facing, read-only snapshots/adapters from the runtime model instead of reshaping the
  runtime model to suit the UI.
- If a UI feature appears to require a change outside that boundary, stop and explain the dependency;
  ask the user for approval before editing core behavior.
- Before finishing, inspect the changed-file list and confirm the diff stayed within the approved UI
  scope. Do not silently include unrelated runtime changes.

## Conventions

- Config option names stay camelCase to remain compatible with Python; Rust identifiers are snake_case.
- Use the crate logging macros (`crate::info!`, `warn!`, `error!`, `debug!`) from `src/utils.rs`.
- `Message` stores deferred/internal fields in `delete_on_post`, not a `_deleteOnPost` field.
- Path mangling is two-phase: `message_adjust_filter` (decides `new_dir`/`new_file`) and
  `message_adjust_post` (applies per-publisher `post_*` settings).
- Python flowcb plugins run through a pyo3 wrapper; see "Python flowcb plugins" below.
- Retry queue files are scoped per run, never shared: `<kind>_retry_<NNN>[_pending].json` for a
  daemon instance (`Config::instance`), `<kind>_retry_pid<PID>[_pending].json` for an ad-hoc run.
  `RetryPlugin::adopt_orphans` takes over queues whose owner is gone (plus the pre-instance
  `post_retry.json` names) by *renaming* them into a staging file — claim, never lock.
- `declare env` is stored per configuration in `Config::declared_env` and applied in
  `BaseFlow::new`, never while parsing. Python does the same (it applies `env_declared` in
  `Instance.start()`, just before `Flow.factory()`): applying at parse time would leak one
  config's environment into every other config parsed in the same process. Python had this
  same bug via `copy.deepcopy(os.environ)` still being an `os._Environ`; see
  MetPX/sarracenia#1703, fixed by PR #1711.
- A second `broker` line binds the previous one with the default topic when no
  `subtopic`/`topic` resolved it (`Config::broker_unresolved`), rather than discarding it.
  This is a deliberate divergence from Python, whose `broker` setter overwrites and silently
  loses the first broker; the interleaved `broker`/`subtopic` pattern used by Python's own
  examples and tests behaves identically in both.

## Python flowcb plugins

`flowcb::get_plugin` matches native Rust plugins first; anything else falls through to the pyo3
wrapper in `src/flow/flowcb/pywrapper.rs`. Native plugins are compiled in and have **no search
path** — there is nothing on disk for them to be found in.

The wrapper searches two roots, highest priority first:

1. `<config dir>/plugins` — user and flow-test drop-ins. Inserted at `sys.path[0]`, matching
   Python's `sys.path.insert(0, get_user_config_dir() + "/plugins")`.
2. each entry of **`$SR3RS_PYTHON_PLUGINS_DIR`** — `:`-separated directories that *contain* a
   `sarracenia` package, e.g. a checkout of the Python sr3 tree on the branch you want to run.
   Point it at the checkout root (`~/Sarracenia/sr3`), not at `.../sarracenia`.

Entries are inserted ahead of site-packages, so a checkout beats an installed `sarracenia`. The
current working directory is deliberately **not** searched, and neither is any path baked in at
build time.

**Seeding.** A root whose `sarracenia/` has no `__init__.py` is a *partial overlay*: as a namespace
portion it would silently lose to any installed `sarracenia`, so its `.py` files are loaded into
`sys.modules` by absolute path first. Roots that do ship `sarracenia/__init__.py` win by `sys.path`
position and are **never** seeded — executing a whole checkout's modules up front runs upstream
top-level code (measured: it starts a live `subscribe/flow_demo` against a real broker and never
returns). Do not "simplify" this into a blanket walk over every `.py`.

**Failure is fatal, but per flow.** `BaseFlow::new` returns `Result` and a plugin that will not load
aborts that flow. Commands that build many flows in one process isolate it: `declare` logs the
failure, continues with the remaining configs, then exits non-zero with a summary. `start` is
isolated by construction, since it spawns one `run-instance` process per config per instance — note
that `run-instance` has stderr on `/dev/null`, so `log_unbuildable_flow` mirrors the error into the
per-instance log file. `post` takes exactly one configuration, like `foreground`; the paths to
announce are `post_paths` the flow loops over, matching Python's `sarracenia.config.one_config`.

## v2 config conversion

`src/config/convert.rs` is a faithful port of Python's `sr3 convert`, including historical quirks,
comment text, and ordering. Output must remain **byte-for-byte identical** to Python for the flow-test
configs. Do not "clean up" or modernize generated output. It reads v2 configs from the `sarra` sibling
of the active v3 config dir, needs `--wololo` to overwrite, and `--dangerWillRobinson=N` for batches.

## Flow / integration tests

These are not `cargo test`; the harness lives outside this repo (`sr_insects` / Sarracenia bugs
directories, e.g. `~/Sarracenia/bugs/<test>/`). Each test dir has `flow_setup.sh`, `flow_check.sh`,
`flow_cleanup.sh`, `flow_include.sh`. They require a running RabbitMQ plus local FTP/SFTP/test web
servers and a shared docroot.

- Export `SR_DEV_APPNAME=sr3rs` so the scripts select Rust binaries and counters. Without it they
  assume Python.
- Runtime configs: `~/.config/sr3rs`; state and logs: `~/.cache/sr3rs`.
- `flow_check.sh` only reads logs and is safe to re-run after a setup; `flow_cleanup.sh` resets state.
  A full setup can take ~10 minutes (e.g. `flakey_broker`).
- Keep the baseline `~/.config/sr3rs/admin.conf` and `credentials.conf` when installing test configs.
- CI (`.github/workflows/flow.yml`) is a `which_test` × `osver` matrix, currently on `ubuntu-26.04`
  and `ubuntu-24.04`. Tests whose `flow_*` scripts have been ported to sr3rs: `static_flow`,
  `flakey_broker`, `dynamic_flow`, `restart_server`.
  **`no_mirror` and `partitioned_flow` have never been run against sr3rs** -- their `flow_*` scripts
  are still Python-era, so they are excluded on purpose. A failure there means *unported harness*,
  not an sr3rs regression. Do not "fix" CI by enabling them.
- `travis/flow_autoconfig.sh` installs system packages, adds a PPA, and reconfigures services. It is
  meant for disposable CI/VM images, not a personal machine; do not run it casually.

## Working style

Leave changes in the working tree; do not create git commits. The repository owner reviews and
commits changes themselves.

## Known parity gap

Broker-outage resilience is weaker than Python. In `flakey_broker`, `sr3rs_post` exits when the
broker is down at startup (`Error: IO error: Connection refused`), so a batch can be handled only by
the shim and never counted by the `post/test2_f61` checks. Verify current behavior before treating
this note as still true.
