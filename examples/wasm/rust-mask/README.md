# rust-mask: a WASM processor in Rust

This component replaces `after.email` with `"***"` in each event.

## Build

You need the Rust toolchain with the `wasm32-wasip2` target. Rust builds a
WASM component for this target.

```sh
rustup target add wasm32-wasip2
cargo build --release --target wasm32-wasip2
```

The component is `target/wasm32-wasip2/release/rust_mask.wasm`.

## Use it

1. Copy the component to the same path on every node that can run the
   pipeline (the standby node too).
2. Get its hash:

   ```sh
   sha256sum target/wasm32-wasip2/release/rust_mask.wasm
   ```

3. Put the path and the hash in the processor config (see
   `examples/wasm.yaml`).

A component with another hash stops the pipeline at startup.

## Memory

The guest parses the input, frees it, and then writes the output into a
buffer of the input size. At peak it holds about 3 times its input, below
the 4 times that a chunk allows (see "WASM" in `docs/src/processors.md`).
