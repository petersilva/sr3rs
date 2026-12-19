# Legacy libc-shim regression suite

These are isolated copies of the real-binary tests from `metpx-sr3c`. The C
checkout and its Makefile are left untouched. `libsr3shim.c` here is only a
small file-operation payload copied by several tests; it is not built.

The operation scripts still exercise the same binaries and operations. The
test runner stages the generated poster config under the Rust-only config root
in a temporary HOME, and the copied checker accepts `SR3RS_SHIM_EVENT` records
in addition to the legacy C log format.
The copied scripts invoke `sr3rs` and write flow configs under
`~/.config/sr3rs`; the original C versions continue to use `sr3`.

Run `make test_shim_post` first, then `make test_shim` with the same broker and
local services required by the original suite. The source `metpx-sr3c` tests
remain untouched.
