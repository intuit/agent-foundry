# Contributing to Agent Foundry

Start with the [quickstart](README.md#quickstart). It walks through registering a WebAssembly module and running a two-step workflow on your machine. See the [Code of Conduct](CODE_OF_CONDUCT.md) for community standards and reporting options.

## Choose a change

Use the Issues tab for questions, bug reports and feature proposals. For larger changes, describe the use case and the public interface you expect before writing code. Report security concerns privately by following [SECURITY.md](SECURITY.md).

Fork the repository, create a branch from `main` and keep each pull request focused on one change. The [code owners](.github/CODEOWNERS) review changes across the workspace. Maintainers aim to give an initial response within seven days.

## Set up the workspace

Install rustup, a C compiler and a linker. Run these commands at the repository root. Rustup reads the pinned version and components from [rust-toolchain.toml](rust-toolchain.toml).

```sh
cargo build --locked --workspace
cargo test --locked -p foundry-engine
```

Replace `foundry-engine` with the crate you are changing. For gateway and SDK changes, exercise the [end-to-end tests](crates/foundry-gateway/tests/gateway_e2e.rs) with the following command.

```sh
cargo test --locked -p foundry-gateway --test gateway_e2e
```

The [Golem integration](integrations/golem-foundry/README.md) builds in the host workspace. Follow its separate installation and test instructions when changing that adapter.

## Verify the change

Format Rust with `cargo fmt --all`. Add regression coverage for fixes and cover success and failure paths for new behavior. Use synthetic data and local fixtures. Keep credentials, generated binaries and local databases out of commits. When changing a public API or configuration setting, update the usage examples and [changelog](CHANGELOG.md).

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
```

The [CI workflow](.github/workflows/ci.yml) runs the release checks on pull requests and pushes to `main`. Before enabling Actions on GitHub Enterprise, set `CI_RUNNER` to the label of an isolated Linux runner with rustup, a C toolchain, Docker and jq.

The storage contract runs against memory and SQLite by default. To include PostgreSQL, set `FOUNDRY_TEST_POSTGRES` to a disposable PostgreSQL URL and run `cargo test --locked -p foundry-snapshot --test store_contract`. The test account must be able to create and drop a temporary database.

Run [`./scripts/check-release.sh`](scripts/check-release.sh) to build, lint and test the workspace with PostgreSQL 16 on loopback. The script needs Bash, Docker and jq in addition to the Rust build tools. It also checks that local packages declare Apache-2.0 and registry dependencies come from crates.io and declare a license. Review the license terms of new dependencies separately.

To inspect line coverage locally, install `cargo-llvm-cov`, add the `llvm-tools-preview` rustup component and run `cargo llvm-cov --locked --workspace --summary-only`. Aim for at least 80% workspace line coverage. Include relevant coverage changes in the pull request.

## Submit a pull request

Use a short conventional commit subject such as `fix: preserve the workflow version on resume`. Open a pull request against `main`, link any related issue, and explain how you verified the change. Mention any compatibility impact, particularly for saved snapshots, guest modules or MCP clients.

By submitting a contribution, you agree to license it under the project's [Apache License 2.0](LICENSE).
