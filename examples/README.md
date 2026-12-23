# Examples

CI builds and tests these against the SDK in this repository on every change.

| Example | What it shows |
| --- | --- |
| [`quickstart`](quickstart/main.go) | Two tasks and a workflow, with a worker and a client in one program, and tests that need no engine |
| [`guide`](guide/guide.go) | The code of the [README](../README.md), piece by piece |

The quickstart needs a running ORCHER engine, on `localhost:50051` unless
`ORCHER_SERVER_URL` says otherwise, and the namespace `examples`. Create it once
with the [CLI](https://github.com/orcher-io/cli):

```bash
orcher namespace create examples
go run ./examples/quickstart
```
