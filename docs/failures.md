# How the Push Client and Server Handle Each Failure

The browser client `@hpcsc/push` and the Go server `github.com/hpcsc/push` interact at 12 points in the life of a connection. This page shows each point, and how each side handles 18 failures at those points.

An interactive version of this page is in [`failure-map.html`](failure-map.html): a click on a failure marks its arrows in the diagram. GitHub shows that file as source text, so open it in a browser, or at <https://hpcsc.github.io/push/failure-map.html> when GitHub Pages serves the `docs` folder.

## The Interaction Points

![The browser client, the load balancer, the push server and your service, with a numbered arrow for each interaction](interactions.svg)

Each numbered arrow is one interaction point. An arrow to the right is a request of the browser, and an arrow to the left is an answer or a message of the server. The arrows with no number are calls inside one side. The blue boxes come from the module, and the yellow boxes are the code of your project.

### 1. Get the credentials

Browser client → Your code.

```text
pages that your server renders: the cookie of the sign-in
← Set-Cookie: session=…; HttpOnly; Secure

an API: the token function of the app
token() → "eyJhbGciOi…"
```

- The server reads the credentials with `push.Cookie` or `push.Bearer`, and the client sends what that function reads.
- With a session cookie, the browser sends the cookie by itself, and the client has no `token` function.
- With a token, the client calls the `token` function before each connect. `null` means that the user is signed out: the client stops and does not try again. A thrown error makes the client try again with backoff.

Failures at this point: [Token or snapshot fails](#the-token-or-the-snapshot-request-fails), [Auth expires](#the-auth-expires-on-an-open-socket), [No headers on handshake](#a-browser-cannot-send-a-token-on-the-handshake).

Code: `browser/src/connection.ts · connect`.

### 2. Open the WebSocket

Browser client → Push server.

```text
GET /api/ws?reconnect=1
Origin: https://app.example.com
Cookie: session=…                       (a session cookie)
Sec-WebSocket-Protocol: push.v1, bearer.ZXlKaGJH…   (an API)
← 101 Switching Protocols
← Sec-WebSocket-Protocol: push.v1
```

- The socket handler checks, in this order: a drain (`503`), a full instance (`503`), an error of `verify` (`500`), and the `Origin` header (`403`).
- `push.Cookie` or `push.Bearer` gives the credential to your `verify` function. For a refused credential, the handler opens the socket and closes it at once with `4004`, because a page cannot read the status of a refused handshake.
- The handler selects the protocol `push.v1`. A browser fails a handshake that offers protocols and gets none back.
- `reconnect=1` marks a reconnect in the metrics.

Failures at this point: [Full instance](#an-instance-gets-more-sockets-than-it-can-carry), [Sign-out on an open socket](#the-user-signs-out-while-a-socket-is-open), [No headers on handshake](#a-browser-cannot-send-a-token-on-the-handshake), [Cross-site socket](#a-page-on-another-site-opens-a-socket-for-the-user).

Code: `server.go · SocketHandler`, `cookie.go`, `bearer.go`.

### 3. Welcome

Push server → Browser client.

```text
{"type": "welcome", "instance": "a",
 "build": "2026.11.29-3f2c1a",
 "connection": "6JNGFZMV4S",
 "heartbeat_ms": 25000,
 "auth_expires_at": "2026-11-14T03:40:00Z"}
```

- The first message of each connection. It gives the heartbeat interval and the end of the auth of this connection.
- On welcome, the client subscribes each of its topics. A topic with no cursor loads its snapshot first.
- With `Settings.Build`, the welcome names the build of the server. The client calls `onBuildChanged` when it differs from the build of the page.
- After 10 s of a healthy connection, the client resets its backoff.

Failures at this point: [Old page after a deploy](#a-page-of-an-old-build-stays-open-after-a-deploy), [Auth expires](#the-auth-expires-on-an-open-socket).

Code: `connection.go · run`, `browser/src/connection.ts · welcome`.

### 4. Load the snapshot

Browser client → Your code.

```text
GET /api/accounts/account-123
← {"balance": 120,
   "position": "…0748.…1052"}
```

- Your snapshot endpoint returns the state of the topic and the position of the last update in that state.
- The client keeps that position as the cursor of the topic. It loads a snapshot after welcome for a topic with no cursor, and again after resync.
- A failed load tries again in 2 s. A `403` marks the topic forbidden.

Failures at this point: [Token or snapshot fails](#the-token-or-the-snapshot-request-fails), [Snapshot gap](#an-update-lands-between-the-snapshot-and-the-subscription).

Code: `browser/src/connection.ts · sync`.

### 5. Subscribe to a topic

Browser client → Push server.

```text
{"type": "subscribe", "topic": "account-123",
 "after": "…0748.…1052"}
```

- `Access.CanSubscribe` checks the topic. A refusal answers an error with the code `forbidden`.
- The subscription joins the topic before the replay reads, and holds live updates until the replay is sent.
- `after` is necessary. Without it, the server answers `missing_after`.

Failures at this point: [Missed updates](#a-client-misses-updates-while-it-reconnects), [Snapshot gap](#an-update-lands-between-the-snapshot-and-the-subscription), [Forbidden topic](#a-user-subscribes-to-a-topic-that-they-cannot-read), [Client sends too much](#a-client-sends-too-much).

Code: `connection.go · subscribe`, `subscription.go`.

### 6. Read the replay

Push server → Your code.

```text
recent updates in memory
  → else History.UpdatesAfter(ctx,
        "account-123", after, 200)
```

- The server reads its recent updates first, so a short gap needs no database call.
- Only a cursor before the recent updates reads `History`, with at most 8 calls at the same time on one instance.
- A gap larger than `MaxReplayUpdates` answers `resync`.

Failures at this point: [Missed updates](#a-client-misses-updates-while-it-reconnects), [Reconnect storm](#a-reconnect-storm-floods-the-database).

Code: `topics.go · replay`, `internal/recent/updates.go`.

### 7. Subscribed, then the replay

Push server → Browser client.

```text
{"type": "subscribed", "topic": "account-123",
 "replayed": 3}
{"type": "update", "position": "…1053", …}  × 3
```

- The replayed updates come first, then the live updates that waited, then new live updates.
- The subscription sends an update only when its position is after the last position it sent.

Failures at this point: [Missed updates](#a-client-misses-updates-while-it-reconnects), [Snapshot gap](#an-update-lands-between-the-snapshot-and-the-subscription), [Duplicates](#an-update-arrives-twice).

Code: `subscription.go · finishReplay`.

### 8. Publish an update

Your code → Push server.

```text
source reads new events below the watermark
  → server.Publish(push.Update{
      Topic, Key, Position, Data})
```

- Your source calls `Publish` for each new event, in position order, with no gap.
- `Publish` encodes the update one time. Every connection on the topic gets the same bytes.
- The recent updates get the update before the subscribers, so a subscription that joins between the two finds it in its replay.

Failures at this point: [Late commit](#the-source-skips-an-update-that-commits-late).

Code: `topics.go · publish`, `your source`.

### 9. Send a live update

Push server → Browser client.

```text
{"type": "update", "topic": "account-123",
 "position": "…0749.…0001",
 "data": {"type": "MoneyDeposited", "amount": 50}}
```

- Each connection has a send queue and one write loop, so a slow socket blocks no other connection.
- An update with a key replaces the waiting update with the same key. An update with no key never merges.
- The client applies the update only when its position is after the cursor, then moves the cursor.

Failures at this point: [Duplicates](#an-update-arrives-twice), [Slow client](#a-client-reads-slowly).

Code: `internal/send/queue.go`, `browser/src/connection.ts · update`.

### 10. Heartbeat

Browser client ⇄ Push server.

```text
{"type": "ping", "id": 7}
← {"type": "pong", "id": 7}
```

- The browser cannot see protocol ping frames, so the ping is a message.
- The client sends a ping each `heartbeat_ms`. No pong by the next ping: it drops the socket with `4900`.
- The server closes a socket with no message for two intervals, with `4003`.

Failures at this point: [Silent dead socket](#the-network-dies-without-a-close-frame), [Client sends too much](#a-client-sends-too-much).

Code: `connection.go · watch`, `browser/src/connection.ts · beat`.

### 11. Health check

Load balancer → Push server.

```text
GET /healthz
← 200 ok
← 503 draining   (from the start of a drain)
```

- The health check fails at the start of a drain, so the load balancer sends no new socket to this instance.
- `DrainDelay` must be longer than the time in which the load balancer sees the failed check.

Failures at this point: [Deploy](#a-deploy-closes-every-socket-of-an-instance).

Code: `server.go · HealthHandler, Drain`.

### 12. Close with a code

Push server → Browser client.

```text
close frame  1012 server restart
close frame  4001 auth expired
…
```

- The server closes with a code that tells the client what to do next. The table at the bottom lists them.
- The client waits by the code. After `4001` or `4005`, it reconnects at once. After `4000`, it waits up to 1 s, and after `1012`, up to 3 s. After `4004`, it stops as signed out.
- After every other code, it waits with exponential backoff and full jitter, up to 30 s.

Failures at this point: [Silent dead socket](#the-network-dies-without-a-close-frame), [Deploy](#a-deploy-closes-every-socket-of-an-instance), [Load stays on old instances](#the-load-stays-on-old-instances-after-a-scale-out), [Auth expires](#the-auth-expires-on-an-open-socket), [Sign-out on an open socket](#the-user-signs-out-while-a-socket-is-open).

Code: `connection.go · close`, `browser/src/connection.ts · closed`.

## The Failures

Each failure shows what breaks, what detects it, what handles it, and how the client recovers. The settings show the defaults of `push.DefaultSettings()`.

### Connection health

#### The network dies without a close frame

A half-open TCP connection gives no error on either side. Only a heartbeat finds it.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Network | A laptop sleeps, or a NAT drops its mapping. No close frame reaches either side, so both sockets look open. |
| Detects | Browser client | The client sends a ping each `heartbeat_ms`. When a ping has no pong by the next ping, it drops the socket with `4900`. |
| Detects | Push server | The server closes a socket with no message for two intervals, with `4003`, and frees its send queue. |
| Recovers | Browser client | The client reconnects with backoff and subscribes with its cursor. The server replays what the client missed. |

Points: [10. Heartbeat](#10-heartbeat), [12. Close with a code](#12-close-with-a-code).

| Setting | Default | Rule |
| --- | --- | --- |
| `HeartbeatInterval` | 25 s | Must be shorter than the idle timeout of every proxy on the path |

Code: `connection.go · watch`, `browser/src/connection.ts · beat`.

#### The token or the snapshot request fails

Both are HTTP requests outside the socket, so the client handles their failures itself.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Network | The token function or the snapshot endpoint fails, or the network is down. |
| Handles | Browser client | A failed token function tries again with exponential backoff. A failed snapshot load tries again in 2 s. |
| Handles | Browser client | A token function that returns `null` stops the client as signed out. A snapshot answer of `403` marks the topic forbidden. |
| Recovers | Browser client | After the user signs in again, the app calls `start`, and the client connects. |

Points: [1. Get the credentials](#1-get-the-credentials), [4. Load the snapshot](#4-load-the-snapshot).

Code: `browser/src/connection.ts · connect, sync`.

### Delivery

#### A client misses updates while it reconnects

With a cursor for each topic, a reconnect replays only the gap.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Network | The socket closes. Updates keep coming on the topic while the client reconnects. |
| Handles | Browser client | The client keeps a cursor for each topic: the position of the last update that it applied. It subscribes with `after` set to the cursor. |
| Handles | Push server | The server replays the updates after the cursor from its recent updates, or else from `History`. |
| Recovers | Browser client | When the gap is larger than `MaxReplayUpdates`, the server answers `resync`, and the client loads a new snapshot. |

Points: [5. Subscribe to a topic](#5-subscribe-to-a-topic), [6. Read the replay](#6-read-the-replay), [7. Subscribed, then the replay](#7-subscribed-then-the-replay).

| Setting | Default | Rule |
| --- | --- | --- |
| `MaxReplayUpdates` | 200 | The largest replay. Must be smaller than SendQueueSize |
| `MaxRecentUpdates` | 10,000 | The published updates that the server keeps for replays |

Code: `topics.go · replay`, `internal/recent/updates.go`, `browser/src/connection.ts · resync`.

#### An update lands between the snapshot and the subscription

The snapshot and the subscription are two requests, so updates can fall between them.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Your code | An update commits after the snapshot read, but before the subscription exists. |
| Handles | Push server | The subscription joins the topic first, then reads the replay. An update that commits after the read arrives as a live update. |
| Handles | Push server | Live updates wait in the subscription until the replay is sent, so the client gets them in position order. |
| Recovers | Browser client | The snapshot position makes the replay start exactly after the state that the client has. |

Points: [4. Load the snapshot](#4-load-the-snapshot), [5. Subscribe to a topic](#5-subscribe-to-a-topic), [7. Subscribed, then the replay](#7-subscribed-then-the-replay).

Code: `connection.go · subscribe`, `subscription.go`.

#### An update arrives twice

The replay and the live stream can overlap. Both sides compare positions.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Push server | An update can arrive in the replay and again as a live update. |
| Handles | Push server | The subscription sends only updates after the last position that it sent. |
| Handles | Browser client | The client ignores an update at or before its cursor, and counts it as a duplicate. |
| Recovers | Browser client | Each update applies one time, in position order. |

Points: [7. Subscribed, then the replay](#7-subscribed-then-the-replay), [9. Send a live update](#9-send-a-live-update).

Code: `subscription.go · sendNewer`, `browser/src/connection.ts · update`.

#### A client reads slowly

Without a limit, the messages for a slow client grow in the memory of the server.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Browser client | A phone on a slow network reads slower than the server writes. |
| Handles | Push server | Each connection has a send queue of `SendQueueSize` messages. A new update with a key replaces the waiting update with the same key, and goes to the end. |
| Handles | Push server | An update with no key never merges. A full queue closes the socket with `4002`. A write that takes longer than `WriteTimeout` ends the socket. |
| Recovers | Browser client | The client reconnects with backoff, then replays or loads a new snapshot. |

Points: [9. Send a live update](#9-send-a-live-update).

| Setting | Default | Rule |
| --- | --- | --- |
| `SendQueueSize` | 256 | The messages that can wait for one connection |
| `WriteTimeout` | 10 s | The longest time for one write to a socket |

Code: `internal/send/queue.go`, `connection.go · sendFrame`.

#### The source skips an update that commits late

The server trusts the order of the source, so the source must not pass a position too early.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Your code | Two transactions take positions 10 and 11, and 11 commits first. A source that reads 11 never sees 10. |
| Handles | Your code | The source reads only the events of finished transactions: the events below `pg_snapshot_xmin(pg_current_snapshot())`. Event 11 waits until transaction 10 ends. |
| Handles | Your code | The source calls `Publish` in position order, with no gap. |
| Recovers | Push server | Every subscriber gets every update, in order. |

Points: [8. Publish an update](#8-publish-an-update).

Code: `your source`, `README · Updates`.

### Load and deploys

#### A deploy closes every socket of an instance

A drain moves the clients to other instances in batches, not all in the same second.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Push server | A deploy stops an instance that has thousands of open sockets. |
| Handles | Push server | On SIGTERM, `Drain` fails the health check at once, so the load balancer stops sending new sockets. |
| Handles | Push server | After `DrainDelay`, it closes the sockets in 10 batches over `DrainPeriod`, with `1012`. |
| Recovers | Browser client | Each client waits a random time of up to 3 s, connects to another instance, and replays from the recent updates there. |

Points: [11. Health check](#11-health-check), [12. Close with a code](#12-close-with-a-code).

| Setting | Default | Rule |
| --- | --- | --- |
| `DrainDelay` | 5 s | Must be longer than the time in which the load balancer sees the failed check |
| `DrainPeriod` | 10 s | The time over which a drain closes all sockets |

Code: `server.go · Drain, HealthHandler`.

#### A reconnect storm floods the database

Each reconnect replays its gap. Thousands at once must not all reach the database.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Browser client | Thousands of clients reconnect in the same seconds, and each one replays its gap. |
| Handles | Push server | Replays read the recent updates in memory first, with no database call. |
| Handles | Push server | At most `MaxConcurrentReplays` History calls run at the same time. A replay that waits longer than `ReplayTimeout` closes with `1013`. |
| Recovers | Browser client | The client reconnects with backoff and full jitter, so the tries spread out. |

Points: [6. Read the replay](#6-read-the-replay).

| Setting | Default | Rule |
| --- | --- | --- |
| `MaxConcurrentReplays` | 8 | The History calls at the same time on one instance |
| `ReplayTimeout` | 5 s | The wait for a slot plus the History call |

Code: `topics.go · replay`.

#### An instance gets more sockets than it can carry

Each idle socket costs about 40 KB in the load test, so an instance needs a ceiling.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Push server | An instance gets more sockets than its memory can carry. |
| Handles | Push server | Above `MaxConnections`, the socket handler answers `503` before it calls `verify`. |
| Recovers | Browser client | The client treats the failed handshake as a close and backs off. Then the load balancer can pick another instance. |

Points: [2. Open the WebSocket](#2-open-the-websocket).

| Setting | Default | Rule |
| --- | --- | --- |
| `MaxConnections` | 10,000 | The open sockets of one instance. 0 turns the limit off |

Code: `server.go · SocketHandler, admit`.

#### The load stays on old instances after a scale-out

Long-lived sockets never move by themselves.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Load balancer | After a scale-out, the old instances keep their sockets, and the new instances stay idle. |
| Handles | Push server | Each socket closes at `MaxAge` minus a random value of up to 20 %, with `4000`. |
| Recovers | Browser client | The client reconnects within 1 s, and the load balancer can place it on a new instance. |

Points: [12. Close with a code](#12-close-with-a-code).

| Setting | Default | Rule |
| --- | --- | --- |
| `MaxAge` | 30 min | The age at which a socket closes, minus up to 20 % |

Code: `connection.go · watch`.

#### A page of an old build stays open after a deploy

A deploy replaces the code of the server, but not the pages that are open.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Your code | A deploy changes the code of your service, and the format of the updates can change with it. A page of the old build reconnects to an instance of the new build. |
| Detects | Browser client | The server names its build in `welcome`. The client compares it with the `build` option of the page, and calls `onBuildChanged` when they differ. |
| Recovers | Browser client | The app asks the user to reload the page, or reloads it at the next navigation. During a rolling deploy, the build of the server can be older than the build of the page. |

Points: [3. Welcome](#3-welcome).

| Setting | Default | Rule |
| --- | --- | --- |
| `Build` | empty | The build of the service, in `welcome` |

Code: `connection.go · run`, `browser/src/connection.ts · welcome`.

### Auth and abuse

#### The auth expires on an open socket

A socket can live longer than the session that opened it.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Your code | The session or the token of the user ends while the socket is open. |
| Handles | Push server | The server sets the end of the auth to the session expiry or `AuthTTL`, whichever comes first, and sends it in `welcome`. At that time it closes with `4001`. |
| Recovers | Browser client | The client reconnects at once, with a new token for an API. If the user is signed out, the server refuses the credentials with `4004`, and the client stops. |

Points: [1. Get the credentials](#1-get-the-credentials), [3. Welcome](#3-welcome), [12. Close with a code](#12-close-with-a-code).

| Setting | Default | Rule |
| --- | --- | --- |
| `AuthTTL` | 15 min | The longest auth of one socket. A shorter session expiry wins |

Code: `connection.go · newConnection, watch`.

#### The user signs out while a socket is open

A sign-out or a lost permission ends the auth before its expiry, but the socket stays open.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Your code | The user signs out, or loses a permission, while the socket is open. `Access` runs only at subscribe, so the socket still gets the updates. |
| Handles | Your code | Your source reads the event of the sign-out, and calls `RevokeAuth` with the user. Each instance reads every event, so each instance gets the call. |
| Handles | Push server | Each instance closes every socket of the user with `4005`. |
| Recovers | Browser client | The client reconnects at once. After a sign-out, `verify` refuses the credentials with `4004`, and the client stops. After a lost permission, `Access` refuses the topic with `forbidden`. |

Points: [2. Open the WebSocket](#2-open-the-websocket), [12. Close with a code](#12-close-with-a-code).

Code: `server.go · RevokeAuth`, `your source`, `browser/src/connection.ts · closed`.

#### A browser cannot send a token on the handshake

The WebSocket API of the browser has no way to set an Authorization header.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Browser client | The browser cannot put a bearer token on the WebSocket handshake. |
| Handles | Browser client | For pages that your server renders, the browser sends the session cookie by itself. For an API, the client offers the token as the protocol `bearer.<base64url>`, next to `push.v1`. |
| Handles | Push server | `push.Cookie` or `push.Bearer` gives the credential to your `verify` function, and the handler selects `push.v1`. A refused credential gets `4004`, because a page cannot read the status of a refused handshake. |
| Recovers | Browser client | After `4004`, the client stops as signed out. The app calls `start` after the user signs in again. |

Points: [1. Get the credentials](#1-get-the-credentials), [2. Open the WebSocket](#2-open-the-websocket).

Code: `cookie.go`, `bearer.go`, `server.go · SocketHandler`, `browser/src/connection.ts · connect, closed`.

#### A page on another site opens a socket for the user

Browsers do not apply CORS to WebSockets, so the server must check the origin itself.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Browser client | A page on another site opens a socket to your API, and the browser sends the cookies of the user. |
| Handles | Push server | `websocket.Accept` refuses a request whose `Origin` is not the host or one of `OriginPatterns`, with `403`. |
| Recovers | Push server | Only pages on your own host, or on the hosts that you allow, can open a socket. |

Points: [2. Open the WebSocket](#2-open-the-websocket).

| Setting | Default | Rule |
| --- | --- | --- |
| `OriginPatterns` | empty | The other hosts whose pages can open a socket |

Code: `server.go · SocketHandler`.

#### A user subscribes to a topic that they cannot read

The cookie or the token says who the user is. Each subscription still needs its own check.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Browser client | A user subscribes to a topic of another user. |
| Handles | Push server | `Access.CanSubscribe` refuses it, and the server answers an error with the code `forbidden`. The other topics on the socket keep working. |
| Recovers | Browser client | The client marks the topic forbidden, and does not subscribe to it again. |

Points: [5. Subscribe to a topic](#5-subscribe-to-a-topic).

Code: `connection.go · subscribe`, `your Access`.

#### A client sends too much

A buggy or hostile client must not cost the server more than one socket.

| Stage | Who | What happens |
| --- | --- | --- |
| Breaks | Browser client | A client sends messages in a loop, or one very large message. |
| Handles | Push server | More than `MessagesPerSecond` (burst `MessageBurst`) closes the socket with `1008`. A message larger than `MaxMessageBytes` closes it with `1009`. |
| Recovers | Browser client | The client reconnects with backoff. |

Points: [5. Subscribe to a topic](#5-subscribe-to-a-topic), [10. Heartbeat](#10-heartbeat).

| Setting | Default | Rule |
| --- | --- | --- |
| `MessagesPerSecond` | 10 | The rate limit for client messages |
| `MessageBurst` | 20 | The burst above the rate |
| `MaxMessageBytes` | 4,096 | The largest client message |

Code: `connection.go · readLoop`.

## Close Codes

The server closes a socket with a code that tells the client what to do next. Code `4900` is the only code that the client sends.

| Code | Sent by | Meaning | What the client does | Failure |
| --- | --- | --- | --- | --- |
| `1008` | Server | Too many messages from the client | Reconnect with backoff | [Client sends too much](#a-client-sends-too-much) |
| `1009` | Server | A client message is larger than MaxMessageBytes | Reconnect with backoff | [Client sends too much](#a-client-sends-too-much) |
| `1012` | Server | The instance drains | Wait a random time of up to 3 s, then reconnect | [Deploy](#a-deploy-closes-every-socket-of-an-instance) |
| `1013` | Server | No History slot before ReplayTimeout | Reconnect with backoff | [Reconnect storm](#a-reconnect-storm-floods-the-database) |
| `4000` | Server | The socket reached its maximum age | Wait a random time of up to 1 s, then reconnect | [Load stays on old instances](#the-load-stays-on-old-instances-after-a-scale-out) |
| `4001` | Server | The auth expired | Reconnect at once, with a new token for an API | [Auth expires](#the-auth-expires-on-an-open-socket) |
| `4002` | Server | The send queue is full | Reconnect with backoff, then replay or resync | [Slow client](#a-client-reads-slowly) |
| `4003` | Server | No message from the client for two heartbeats | Reconnect with backoff | [Silent dead socket](#the-network-dies-without-a-close-frame) |
| `4004` | Server | verify refused the credentials of the handshake | Stop as signed out | [No headers on handshake](#a-browser-cannot-send-a-token-on-the-handshake) |
| `4005` | Server | RevokeAuth closed the sockets of the user | Reconnect at once, with a new token for an API | [Sign-out on an open socket](#the-user-signs-out-while-a-socket-is-open) |
| `4900` | Client | A ping got no pong by the next ping | Drop the socket and reconnect with backoff | [Silent dead socket](#the-network-dies-without-a-close-frame) |
