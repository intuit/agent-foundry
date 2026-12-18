# Agent Foundry tools for Golem

This optional crate belongs in a Golem workspace with `golem-core` and `golem-mcp`. It uses Golem's workspace dependencies and keeps Golem out of the Foundry server's dependency graph. Tested with Golem 0.47.0.

The adapter requires a separate Golem 0.47.0 source checkout with the `crates/*` workspace layout. Skip this step for standalone Foundry. From the Foundry root, set `GOLEM_DIR` to that checkout. To check compatibility without editing it, run the following commands in Bash.

```bash
(
  set -eo pipefail
  host=$(mktemp -d)
  trap 'rm -rf "$host"' EXIT
  git -C "${GOLEM_DIR:?Set GOLEM_DIR to your Golem checkout}" archive HEAD | tar -x -C "$host"
  cp -R integrations/golem-foundry "$host/crates/"
  cargo test --manifest-path "$host/Cargo.toml" -p golem-foundry
)
```

To install the adapter in your checkout, verify that `crates/golem-foundry` does not already exist. The following commands add the crate and update the host lockfile.

```sh
test ! -e "${GOLEM_DIR:?}/crates/golem-foundry" &&
  cp -R integrations/golem-foundry "$GOLEM_DIR/crates/" &&
  cargo test --manifest-path "$GOLEM_DIR/Cargo.toml" -p golem-foundry
```

Add a path dependency on the new crate to the application that registers tools. Construct the bridge at startup and register each entry from `bridge.tools()` through the host's normal capability checks.

```rust
let bridge = golem_foundry::bridge(
    "https://foundry.example.org/mcp",
    post,
    move |key| credentials.live_token(key),
)?;
```

Here `post` is an `Arc<dyn golem_mcp::client::Post>` supplied by the host. It must refuse redirects. The host's credential lookup returns `Option<String>` containing a current raw bearer token for that exact `SessionKey`. Return `None` when the token is absent or expired. Use HTTPS for remote endpoints. Local development also permits HTTP on loopback.

Run Foundry with `FOUNDRY_AUTH_MODE=session`. Bind Golem's trusted scope to the same app that the issuer puts in the token's `app` claim. The host must create the preview before publication. The bridge never discovers tools without a session and refuses a model-supplied `app` argument.

| Tool | Initiator | Arguments supplied by the caller |
| --- | --- | --- |
| `preview_publish` | Principal | None |
| `preview_publishes` | Principal or model | None |
| `preview_rollback` | Principal | `to_version`, a positive integer |

Results carry Golem's untrusted label. The [tool declarations](src/preview.toml) and [session authenticator](src/lib.rs) are local to the adapter.
