# Changelog

Release versions follow [Semantic Versioning](https://semver.org/). Entries below describe the standalone Rust distribution.

## Unreleased

### Added

- Execute WebAssembly modules with Wasmtime using the native buffer interface or WASI Preview 1.
- Run scheduled jobs and directed workflow graphs with in-memory, SQLite or PostgreSQL storage.
- Register modules, run workflows and manage previews through the HTTP gateway, Rust SDK and command-line client.
- Publish preview snapshots, inspect version history and roll back releases over HTTP and stdio MCP.
- Integrate preview tools with Golem through a session-scoped adapter.
- Add runnable examples for conditional routing, recurring checks and preview rollback, with an [architecture guide](docs/architecture.md) and [HTTP API reference](docs/api.md).

### Security

- Bind unauthenticated development servers to loopback by default and reject WASI host directory mounts.
- Confine session tokens to the named preview and prevent HTTP bindings from forwarding caller credentials.
