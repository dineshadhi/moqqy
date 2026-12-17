# Interop

What moqqy needs to run in the
[MoQ interop runner](https://github.com/englishm/moq-interop-runner), which
tests MoQ Transport implementations against each other at draft-18. The
[Interop workflow](../.github/workflows/interop.yml) uses all of it, weekly
and on pull requests that change the Rust code or this folder; the latest
results are in the main README.

| Path | What it is |
| --- | --- |
| `test-client/` | `moqqy-test-client`, the client the runner drives: reads `RELAY_URL`, `TESTCASE`, `TLS_DISABLE_VERIFY` and `VERBOSE`, prints TAP version 14, and runs on quinn or quiche (`--backend` or `MOQQY_BACKEND`) |
| `Dockerfile` | The runner's two images: the test client, and `moqqy-relay` (from `crates/moqqy-relay`) as a relay |
| `relay-entrypoint.sh` | Starts the relay the way the runner expects: on `MOQT_PORT`, with the certificate it mounts at `/certs` |
| `summarize.py` | Turns the runner's results folders into the Markdown report in the workflow's summary |

Build the images from the repository root:

```sh
docker build -f interop/Dockerfile --target client -t moqqy-test-client .
docker build -f interop/Dockerfile --target relay  -t moqqy-relay .
```

Run the test client by hand against any draft-18 relay:

```sh
cargo run -p moqqy-test-client -- --list
cargo run -p moqqy-test-client -- --relay moqt://localhost:4443 --test NAME
```
