# DeltaForge patch of mysql_common 0.35.5

Upstream: https://github.com/blackbeam/rust_mysql_common (MIT OR Apache-2.0,
license files kept). Used through `[patch.crates-io]` in the workspace
manifest, for the version `mysql_async` 0.36 uses.

## The ed25519 nonce (`src/packets/mod.rs`)

`AuthSwitchRequest::plugin_data()` dropped a last zero byte for every
plugin. Only the password plugins (`mysql_native_password`,
`caching_sha2_password`, `sha256_password`, `mysql_old_password`) send a
zero-terminated scramble. MariaDB's `client_ed25519` sends a 32-byte random
nonce without a terminator, so when its last byte was zero (one login in
256) the client signed 31 bytes and the server refused the login (`ERROR
1045 Access denied`). `mysql_async` takes the nonce of an auth switch from
this method, so a source with an ed25519 account failed at random to open
its SQL connection.

The fix is upstream's (mysql_common 0.38.2): drop the terminator only for
the password plugins. 0.35.5 has no `Sha256Password` variant, so that plugin
is matched by name.

Covered by the workspace test
`sources::mariadb::tests::an_ed25519_nonce_ending_in_zero_keeps_all_32_bytes`
(the crate's own tests need `--features test`, which downloads and builds
MySQL's C++ sources; the gate runs this crate at level `lib`).

Remove this copy when a `mysql_async` release uses mysql_common 0.38.2 or
newer.
