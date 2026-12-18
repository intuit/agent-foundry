# Working examples

Build the [workspace](../README.md#install) and start a fresh `./target/debug/foundry` in one terminal. In a second terminal, run the setup below from the repository root. Each example works independently after setup. The commands use the default in-memory server, Bash and curl. If you ran the quickstart on this server, skip the second registration of `echo`. The scheduling example also uses jq.

```sh
cli=./target/debug/foundry-cli
base=http://127.0.0.1:8080
"$cli" ingot push --name payload-budget --wasm examples/payload-budget.wat --language wat
```

[The module](payload-budget.wat) measures the bytes passed to its `handle` export. It returns `{"large":true}` for more than 32 bytes. The small threshold makes the boundary easy to try. The module uses a single memory page, with 64 bytes reserved for its two responses.

## Route an event to one of two queues

Register [the graph](route-event.json) and send a short and a long event. The first node measures the serialized JSON. Each outgoing edge checks the result. The selected node echoes a queue name so you can inspect the decision without running a message broker.

```sh
"$cli" ingot push --name echo --wasm examples/echo.wat --language wat
"$cli" workflow create --file examples/route-event.json
"$cli" workflow run --name route-event --data '{"event":"ping"}' --wait
"$cli" workflow run --name route-event --data '{"event":"export","description":"weekly inventory report"}' --wait
```

Look at `steps` in each completed run. The short event selects `inline` and the long one selects `batch`. The other branch is skipped. For a real queue, replace the two echo nodes with modules that submit the event using a host binding.

## Schedule a heartbeat and trigger it immediately

[The schedule](hourly-check.json) sends a fixed heartbeat to the same module at the start of every UTC hour. Trigger it manually to see the result and delete the schedule when finished.

```sh
schedule_id=$(curl -fsS "$base/schedules" -H 'Content-Type: application/json' \
  --data-binary @examples/hourly-check.json | jq -er '.id')
curl -fsS -X POST "$base/schedules/$schedule_id/trigger"
"$cli" schedule delete "$schedule_id"
```

The trigger returns a schedule run with `output.large` set to `false`. The trigger takes the schedule ID returned by the server, which differs from the name in the JSON file.

## Publish a preview and roll back a change

This example stores two revisions of a JavaScript module. Use a fresh app name if you repeat it on the same server.

```sh
app="$base/preview/status-card"
curl -fsS -X PUT "$app" -H 'Content-Type: application/json' -d '{}'
curl -fsS "$app/source/status.js" --data-binary 'export const status = "online"'
curl -fsS -X POST "$app/publish"
curl -fsS "$app/source/status.js" --data-binary 'export const status = "maintenance"'
curl -fsS -X POST "$app/publish"
curl -fsS "$app/rollback" -H 'Content-Type: application/json' -d '{"to_version":1}'
curl -fsS "$app/publishes"
```

Compare the three `bundle_hash` values. Version 3 reuses version 1's bundle. Version 2 stays in the history. A rollback records a publication and leaves editable source alone. The standalone server keeps previews in memory, so restarting it clears this history.
