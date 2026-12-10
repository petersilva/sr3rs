# AGENTS.md

Rust re-implementation of Sarracenia v3 (`sr3`). The Python package is the reference
implementation: when in doubt, match its config semantics, message formats, and log/output
behavior. A sibling checkout usually exists at `~/Sarracenia/sr3`.

## Commands

- Build: `cargo build`
- Install binaries to `~/.cargo/bin`: `cargo install --path .`
- Unit tests: `cargo test --lib` (126 tests, ~2s, no broker/services needed)
- Single test: `cargo test --lib <name-substring>`
- Native GUI: `cargo run --bin sr3rs_ui` (or installed `sr3rs_ui`)
- Web UI (WASM): `trunk build`, then `cargo run --bin sr3rs_webui`

`.cargo/config.toml` sets `PYO3_USE_ABI3_FORWARD_COMPATIBILITY=1`; keep it when building
the Python plugin wrapper against newer interpreters.

## Layout / entrypoints

- `src/main.rs` — `sr3rs` CLI, all subcommands (`foreground`, `start`, `status`, `declare`,
  `convert`, `view`, `webui`, ...). Global flags such as `--configDir` and
  `--dangerWillRobinson` precede the subcommand: `sr3rs --wololo convert post/f61.conf`.
- `src/bin/sr3rs_post.rs` — standalone file poster (used by flow tests as `sr3rs_post`).
- `src/bin/sr3rs_ui.rs` — native egui app; `src/bin/sr3rs_webui.rs` — wasm-only browser app.
- `src/config.rs` + `src/config/` — option parsing, defaults, variable expansion, v2→v3 converter.
- `src/flow.rs` + `src/flow/` — flow engine and components (`subscribe`, `sender`, `flowcb/` plugins).
- `src/moth/` — AMQP 0.9.1 / MQTT clients; `src/transfer/` — file/sftp/ftp/http transfer.
- Component is inferred from the config's directory name (`post`, `cpost`, `subscribe`, `poll`,
  `sender`, `watch`, `winnow`, `shovel`, ...), not from a CLI flag.

Most modules are `#[cfg(not(target_arch = "wasm32"))]`. Only `message`, `postformat`, `identity`,
`filemetadata`, and `ui` build for wasm.

## Conventions

- Config option names stay camelCase to remain compatible with Python; Rust identifiers are snake_case.
- Use the crate logging macros (`crate::info!`, `warn!`, `error!`, `debug!`) from `src/utils.rs`.
- `Message` stores deferred/internal fields in `delete_on_post`, not a `_deleteOnPost` field.
- Path mangling is two-phase: `message_adjust_filter` (decides `new_dir`/`new_file`) and
  `message_adjust_post` (applies per-publisher `post_*` settings).
- Python flowcb plugins run through a pyo3 wrapper; the plugin search path is known to be incomplete.
- Retry queue files are scoped per run, never shared: `<kind>_retry_<NNN>[_pending].json` for a
  daemon instance (`Config::instance`), `<kind>_retry_pid<PID>[_pending].json` for an ad-hoc run.
  `RetryPlugin::adopt_orphans` takes over queues whose owner is gone (plus the pre-instance
  `post_retry.json` names) by *renaming* them into a staging file — claim, never lock.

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
- CI (`.github/workflows/flow.yml`) runs `static_flow`, `no_mirror`, `flakey_broker`, `dynamic_flow`,
  `restart_server`, `partitioned_flow` on Ubuntu 22.04/24.04.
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
