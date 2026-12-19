# Legacy libc-shim regression suite

These are isolated copies of the real-binary tests from `metpx-sr3c`. The C
checkout and its Makefile are left untouched. `libsr3shim.c` here is only a
small file-operation payload copied by several tests; it is not built.

The copied tests currently retain their original config paths, preload name,
and Python log checker. Adapt those seams here for `libsr3rs_shim.so` without
changing the original C test suite.
