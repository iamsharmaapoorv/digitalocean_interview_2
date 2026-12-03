# jobq

A REST API backed by an asynchronous job queue. It accepts work submissions, executes them
with configurable retry and timeout semantics, and exposes the full job lifecycle to callers.
The task it was built for is in [GOAL.md](GOAL.md).

This README grows with the project. For now it covers local development.

## Development

Everything runs in Docker, so the only prerequisites are Docker and `make`.

```sh
make test   # run the test suite against a real Postgres
make lint   # ruff and mypy
make help   # list every target
```
