# JavaScript guests for `wasm_processor_bench`

The same three behaviors as the benchmark scripts (pass-through, mask,
filter) as WASM components with a JavaScript engine. They are not checked
in. To build them (Node.js 22 or later):

```sh
npm install
npm run build
```

Then give the directory to the benchmark:

```sh
DF_BENCH_JS_GUESTS=$PWD cargo bench -p processors --bench wasm_processor_bench
```

Without `DF_BENCH_JS_GUESTS` the benchmark skips the JavaScript guests.
