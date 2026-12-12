# Cauce Dart SDK

Client for the sync protocol `syncapi` serves: push the operations this device made, pull only what
it missed. No runtime dependencies.

```dart
final client = SyncClient(baseUrl: 'https://salon.example.com', replicaId: 'replica-a', transport: HttpClientTransport().call);
final pushed = await client.push(ops);
final pulled = await client.pull(since: 0, limit: 100);
```

The transport is injected, so the host app keeps the authentication, proxies and retries it already
has. `OfflineQueue` keeps unsent work: an operation leaves it only when the server answered it,
accepted or rejected, so a network failure or a `401` retries instead of discarding an edit.

```dart
final queue = OfflineQueue(client.push);
queue.enqueue(op);
await queue.flush(); // throws while offline; pending() still holds the work
```

## Test

```sh
cd sdk/dart && dart test
```
