# Agent Foundry

Agent Foundry runs WebAssembly tools and connects them into workflows. Register a module once, invoke it over HTTP or MCP, or use it as a node in a directed acyclic graph. The runtime is written in Rust and uses Wasmtime.

[Quickstart](#quickstart) · [Examples](examples/README.md) · [Architecture](docs/architecture.md) · [HTTP API](docs/api.md) · [Contributing](CONTRIBUTING.md)

## Install

Install Rust with rustup and a C toolchain with a linker. [rust-toolchain.toml](rust-toolchain.toml) pins the compiler. Build all three binaries from the repository root.

```sh
cargo build --locked --workspace
```

## Quickstart

Start the server in one terminal. The default server uses memory and listens on loopback. No database or model credentials are needed.

```sh
./target/debug/foundry
```

In a second terminal at the repository root, run the example with a fresh server.

```sh
cli=./target/debug/foundry-cli
"$cli" health
"$cli" ingot push --name echo --wasm examples/echo.wat --language wat
"$cli" ingot invoke --name echo --data '{"message":"hello"}'
"$cli" workflow create --file examples/echo-pipeline.json
"$cli" workflow run --name echo-pipeline --data '{"message":"hello"}' --wait
```

The invocation echoes the JSON object. The workflow runs the same module twice and returns a completed run with two step results. Inspect [the module](examples/echo.wat) and [the graph](examples/echo-pipeline.json) to see how the input moves through them.

An **Ingot** is a named, versioned module with resource limits. The native interface exports linear memory, `alloc(len: i32) -> i32` and `handle(ptr: i32, len: i32) -> i64`. The result stores the output pointer in the high 32 bits and the length in the low 32 bits. WASI Preview 1 programs can instead export `_start` and use standard input and output.

## Usage

### Try a workflow

| Task | What to look for |
| --- | --- |
| [Route an event](examples/README.md#route-an-event-to-one-of-two-queues) | A WebAssembly module measures each input. Conditional edges select a queue and skip the other branch. |
| [Schedule a heartbeat](examples/README.md#schedule-a-heartbeat-and-trigger-it-immediately) | A UTC schedule can run on demand, so you can inspect the result immediately. |
| [Roll back a preview](examples/README.md#publish-a-preview-and-roll-back-a-change) | Two publications and a rollback produce three versions with two distinct bundle hashes. |

The [architecture guide](docs/architecture.md) follows an event through the engine and explains what survives a restart. The [HTTP API reference](docs/api.md) covers requests, permissions, run states and errors.

### Connect an agent

The gateway accepts JSON-RPC at `POST /mcp`. List the tools after uploading the example.

```sh
curl -fsS http://127.0.0.1:8080/mcp \
  -H 'Content-Type: application/json' \
  -d '{"jsonrpc":"2.0","id":1,"method":"tools/list"}'
```

The list includes `ingot:echo` for callers who can view it. Preview tools can register a template, update source, read errors, publish a snapshot, list versions and roll back. Rollback adds a new version that points to a previous bundle.

For clients that launch a stdio server, run `./target/debug/foundry-mcp`. It connects to the gateway using `FOUNDRY_URL` and optionally `FOUNDRY_TOKEN`. The CLI uses `FOUNDRY_SERVER` and the same token variable.

The optional [Golem adapter](integrations/golem-foundry/) binds preview calls to the current app and obtains credentials from the session host. It builds inside a Golem workspace. Foundry builds independently.

## Configuration

| Setting | Behavior |
| --- | --- |
| `PORT`, `FOUNDRY_BIND_ADDR` | Default port 8080. Set the address explicitly when enabling authentication, which otherwise listens on all interfaces. |
| `FOUNDRY_SNAPSHOT_BACKEND` | `memory` by default, `sqlite` with `FOUNDRY_DB_PATH` (default `foundry.db`), or `postgres` with `FOUNDRY_POSTGRES_DSN`. |
| `FOUNDRY_ROLE` | `all` by default. Split `api`, `runner` and `scheduler` processes require a shared snapshot store. |
| `FOUNDRY_AUTH_MODE` | `disabled` for local development. Other modes are `static`, `oidc`, `session` and `proxy`. |
| `FOUNDRY_BINDINGS` | Comma-separated `name=https://host/path` targets for the `binding_call` host function. |
| `FOUNDRY_WORKSPACE_API=1` | Enables the in-memory project, draft and verification API and `/v1/workspace/mcp`. |

For persistent workflow snapshots and registered modules, start a local instance with SQLite.

```sh
FOUNDRY_SNAPSHOT_BACKEND=sqlite FOUNDRY_DB_PATH=foundry.db ./target/debug/foundry
```

Preview content and publish history live in the serving process. They disappear on restart even when a persistent snapshot store is configured.

## Deployment boundaries

- Keep the unauthenticated server on loopback. Every request gets the local system identity. Protect probes and metrics at the network boundary.
- Static JWT verification uses `FOUNDRY_AUTH_HMAC_SECRET` or `FOUNDRY_AUTH_PUBLIC_KEY_PEM`. OIDC uses `FOUNDRY_AUTH_JWKS_URL`. Configure `FOUNDRY_AUTH_ISSUER` and `FOUNDRY_AUTH_AUDIENCE` to constrain accepted tokens. Proxy mode trusts incoming identity headers and requires a trusted proxy that replaces them.
- Use `session` mode for app-scoped preview access. It uses the configured JWKS endpoint if present, otherwise the static key. Require your issuer to set `sub`, `exp` and a unique `app` identifier. Ordinary preview names share a namespace outside session mode. Serve untrusted preview content on an isolated origin.
- Restrict module and workflow creation to trusted authors. Modules declare their own HTTP host list and binding grants. Enforce outbound network policy outside the process. HTTP bindings do not forward the caller's bearer token. WASI host directory mounts are disabled.
- Default per-invocation limits are 64 MiB and five seconds. Set ceilings with `FOUNDRY_MAX_INGOT_MEMORY_MB` and `FOUNDRY_MAX_INGOT_TIMEOUT_MS`.

## Contributing

Read the [contribution guide](CONTRIBUTING.md) for local setup, testing and pull requests. The [Code of Conduct](CODE_OF_CONDUCT.md) applies to everyone participating in the project. For sensitive reports, follow the [security policy](SECURITY.md).

See the [changelog](CHANGELOG.md) for release notes and [CODEOWNERS](.github/CODEOWNERS) for the current reviewers.

## Development

The [crates](crates/) separate the registry and host functions, execution engine, snapshot stores, authorization, workflow and scheduling logic from the gateway, SDK, CLI and MCP transports.

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

Generate the Rust API documentation with `cargo doc --locked --workspace --no-deps`. Open `target/doc/foundry_sdk/index.html` for the client or `target/doc/foundry_workflow/index.html` for the graph engine.

## License

[Apache License 2.0](LICENSE)
