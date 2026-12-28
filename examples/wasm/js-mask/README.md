# js-mask: a WASM processor in JavaScript

This component replaces `after.email` with `"***"` in each event. `jco`
builds it into a WASM component that contains a JavaScript engine.

## Build

You need Node.js (22 or later).

```sh
npm install
npm run build
```

The build runs:

```sh
jco componentize mask.js \
  --wit ../../../crates/processors/wit/processor.wit \
  --world-name processor --disable all --out mask.wasm
```

`--disable all` removes the optional WASI features (HTTP, standard output,
clocks, random) from the component. The `wasm` processor does not give
HTTP access, so a component that imports HTTP does not load.

## Use it

1. Copy `mask.wasm` to the same path on every node that can run the
   pipeline (the standby node too).
2. Get its hash: `sha256sum mask.wasm`.
3. Put the path and the hash in the processor config (see
   `examples/wasm.yaml`).

## Cost

The component is about 12 MB, and each call starts the JavaScript engine in
a fresh instance. Startup compiles the component once.

The JavaScript engine uses memory before it reads any input, and the parsed
events take more memory than their JSON. On a full chunk this guest can
need more than the 4 times its input that a chunk allows; then the chunk
fails with class `memory` once and DeltaForge cuts it in halves (see
"Chunks" in `docs/src/processors.md`). The batch succeeds, but each cut
costs a failed call. Watch `deltaforge_processor_chunk_splits_total`, and
keep batches smaller than one chunk for this guest, or write the processor
in a compiled language.
