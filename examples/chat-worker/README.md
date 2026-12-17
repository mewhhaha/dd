# Chat Worker Example

This example is a small browser chat built with:

- plain HTML forms/buttons (no custom styling)
- deploy-time static assets for `fixi.js` plus a tiny websocket plugin for UI updates
- a keyed room memory namespace for per-room websocket fanout and persisted message history

## Assets

- browser files live under [examples/chat-worker/assets](assets)
- the root [examples/chat-worker/assets/_headers](assets/_headers) file applies asset-only response headers

## Run locally

Start [the local server](../../README.md#quickstart), then deploy from the repository root.
The [worker config](dd.json) includes the static assets and the `CHAT_ROOM` Memory binding.

```sh
DD_PRIVATE_TOKEN=local-dev ./out/dd deploy-config examples/chat-worker/dd.json
```

Point `chat.example.com` at `127.0.0.1` in your hosts file. Open
`http://chat.example.com:8080/` in two tabs and join the same room to try
live messages. The worker sends WebSocket updates as JSON swap commands.

## Notes

- the room stores `room_id`, `next_seq`, `messages`, `participants`, and `connections` as separate keys
- `room.atomic(tx => ...)` runs a synchronous transaction with explicit `tx.get` and `tx.put` operations
- `tx.accept(request)` accepts a socket; `tx.sockets.send` and `tx.sockets.close` commit socket effects with the room state
- `/assets/fixi.js` and `/assets/ext-fixi-ws.js` are served by the deploy-time asset bundle, not hand-routed in worker code
- this simplified version keeps the last 200 messages per room
