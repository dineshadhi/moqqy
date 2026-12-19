# Interop

What moqqy needs to run in the
[MoQ interop runner](https://github.com/englishm/moq-interop-runner), which
tests MoQ Transport implementations against each other at draft-18. The
[Interop workflow](../.github/workflows/interop.yml) uses all of it weekly,
on every pull request, and on pushes to `main`; the latest
results are in the main README.

| Path | What it is |
| --- | --- |
| `src/` | `moqqy-test-client`, the client the runner drives: reads `RELAY_URL`, `TESTCASE`, `TLS_DISABLE_VERIFY` and `VERBOSE`, prints TAP version 14, and runs on quinn or quiche (`--backend` or `MOQQY_BACKEND`) |
| `relay-entrypoint.sh` | Starts the relay the way the runner expects: on `MOQT_PORT`, with the certificate it mounts at `/certs` |
| `pr_report.py`, `post-comment.cjs` | Build the data-only PR artifact and update the non-passing-results comment |
| `summarize.py` | Turns the runner's results folders into the Markdown report in the workflow's summary |

Build the images from the repository root:

```sh
docker build -f crates/moq-interop/Dockerfile --target client -t moqqy-test-client .
docker build -f crates/moq-interop/Dockerfile --target relay  -t moqqy-relay .
```

Run the test client by hand against any draft-18 relay:

```sh
cargo run -p moq-interop -- --list
cargo run -p moq-interop -- --relay moqt://localhost:4443 --test NAME
```


## Pull request comments

After an Interop run completes, `interop-comment.yml` creates or updates one
comment on the PR. It lists regressions, existing failures, and skips with
reasons; successful runs and cases are omitted. TAP `# SKIP` directives and
whole-run skips are included. Repeated fixture assertions use their worst
outcome and changing measurements are excluded from case identifiers. Previously passing cases or runs missing from
the new report are marked **Not run**, with an explicit note when no reason
was supplied. Missing reports and incomplete workflows link to the run logs.

A **Regression** means a case (or an opaque whole run) passed in the most recent
available successful `main` run with the same pinned runner revision but failed
in this PR. The comment links that baseline. This is an observed interop
regression, not proof that the code caused it: public endpoints can change.
Without a comparable baseline, failures are labelled accordingly rather than
being called regressions. Baseline lookup examines the latest 30 successful
main runs older than the PR run. Pushes to main and the weekly run refresh it.

The comment workflow must be merged to the default branch before it activates.
The first main run establishes a baseline. PR code runs with a read-only token;
a separate workflow checks out only the default branch, validates the small
JSON artifact without extracting or executing its files, and has permission
to post the comment. Fork PRs are supported, and completed runs for superseded
heads cannot replace the current comment. Cancelled runs do not post.

Test the reporting code without Docker or GitHub credentials:

```sh
python3 -m unittest discover -s crates/moq-interop -p 'test_*.py'
node --test crates/moq-interop/test-post-comment.cjs
```
