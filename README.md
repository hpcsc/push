# push

`push` sends updates from a Go server to browsers over WebSockets. It handles the failures of long connections:

- connections that die with no close frame
- updates that a client misses while it reconnects
- clients that read slowly
- auth that expires on an open connection
- deploys that close every connection of an instance
- clients that send too much

A project gives the module the history of its updates, its access rules and its ticket store. The module does the rest.

[docs/failures.md](docs/failures.md) shows where the client and the server interact, and how each side handles each failure. [docs/failure-map.html](docs/failure-map.html) is an interactive version of the same page.

| Package | Contents |
| --- | --- |
| `github.com/hpcsc/push` | The push server, its settings, and the interfaces that a project implements |
| `github.com/hpcsc/push/ticket` | One-time tickets for the WebSocket handshake: `ticket.Store`, the ticket endpoint, and the `Redeemer` for the socket handler |
| `github.com/hpcsc/push/ticket/store` | Two `ticket.Store` types: `store.NewPostgres` for more than one instance, and `store.NewMemory` for tests and one instance |
| `@hpcsc/push` in [`browser/`](browser/README.md) | The browser client in TypeScript, with a React hook |

## How the Module Fits Into a Service

```mermaid
flowchart TB
    browser["Browser client<br/>@hpcsc/push"]
    lb["Load balancer"]
    subgraph instance["Each instance of your service"]
        subgraph library["push module"]
            ticketHandler["ticket.Handler"]
            redeemer["ticket.Redeemer"]
            socketHandler["SocketHandler"]
            healthHandler["HealthHandler and Drain"]
            server["Server<br/>topics, connections, send queues"]
        end
        snapshot["Snapshot endpoint<br/>state and position"]
        authenticate["authenticate<br/>your session or token"]
        tickets["store.NewPostgres<br/>or your own ticket.Store"]
        access["Access"]
        history["History"]
        source["Source"]
    end
    store["Your database<br/>events and tickets"]

    browser --> lb
    lb -->|1. GET snapshot| snapshot
    lb -->|2. POST ticket| ticketHandler
    lb -->|3. WebSocket for the updates| socketHandler
    lb -->|health check| healthHandler
    ticketHandler --> authenticate
    ticketHandler -->|Issue| tickets
    socketHandler --> redeemer
    redeemer -->|Redeem| tickets
    socketHandler --> server
    server -->|CanSubscribe| access
    server -->|UpdatesAfter| history
    source -->|Publish| server
    snapshot --> store
    history --> store
    tickets --> store
    store -->|new events| source

    classDef lib fill:#dbeafe,stroke:#1d4ed8,color:#111827
    classDef yours fill:#fef3c7,stroke:#b45309,color:#111827
    class ticketHandler,redeemer,socketHandler,healthHandler,server,tickets lib
    class snapshot,authenticate,access,history,source yours
```

The blue boxes come from the module. The yellow boxes are the code of your service.

1. The client loads the state of a topic, and the position of the last update in that state, from your snapshot endpoint.
2. The client gets a one-time ticket. `ticket.Handler` asks your `authenticate` function who the user is, and your `ticket.Store` keeps the ticket.
3. The client opens the WebSocket with the ticket and subscribes with the position. `ticket.Redeemer` redeems the ticket for the socket handler. The server checks the topic with your `Access`, and replays the missed updates from your `History`.
4. Your source reads each new event from the database, and calls `server.Publish` with an update for it. The server sends the update to every subscriber of its topic, on this instance.

Each instance runs its own push server, and each source reads every event. So each update reaches the subscribers on every instance, and the load balancer needs no sticky sessions. The load balancer reads the health check, which fails when a drain starts.

## What a Project Implements

| Part | Job |
| --- | --- |
| `History` | Returns the updates of a topic after a position, with a limit. Returns `ErrReplayUnavailable` when it cannot return all of them |
| `Access` | Says whether a user can subscribe to a topic |
| `ticket.Store` | Issues and redeems one-time tickets. With more than one instance, all instances must share the store. `store.NewPostgres` does this with Postgres. Write your own only for another database |
| A source | Calls `server.Publish` with an update for each new event, in position order, with no gap |
| A snapshot endpoint | Returns the state of a topic and the position of the last update in that state |

## Use

```go
server, err := push.NewServer(history, access, push.DefaultSettings(), logger)
if err != nil {
	return err
}

mux.Handle("POST /api/push/tickets", ticket.Handler(tickets, authenticate, logger))
mux.Handle("GET /api/ws", server.SocketHandler(ticket.Redeemer(tickets)))
mux.Handle("GET /healthz", server.HealthHandler())
expvar.Publish("push", server.Metrics())

go source.Run(ctx, server.Publish)

// on SIGTERM
server.Drain(ctx)
httpServer.Shutdown(ctx)
```

- `tickets` is a `ticket.Store`, for example `store.NewPostgres` (see [Tickets in Postgres](#tickets-in-postgres)), or `store.NewMemory(30 * time.Second)` in a test.
- `authenticate` is a `push.AuthenticateFunc`: a `func(*http.Request) (push.Auth, error)`. It returns the user of the request and the end of their auth, for example the expiry of the session. For a request without valid credentials, it returns `push.ErrUnauthenticated`, and the handler answers 401. Another error gives 500.
- `SocketHandler` also takes a `push.AuthenticateFunc`. [Authentication](#authentication) shows the two functions that the module makes, for a session cookie and for a bearer token. With them, a project needs no tickets.
- `http.Server.Shutdown` does not wait for WebSockets, so call `Drain` first.

## Authentication

`SocketHandler` takes a `push.AuthenticateFunc`. The module makes one for each of two kinds of client:

| Client | Function | What the client sends with the handshake |
| --- | --- | --- |
| Pages that your server renders, on the same site as the socket | `push.Cookie("session", verifySession)` | The session cookie |
| A single-page app, or another client of an API | `push.Bearer(verifyToken)` | The protocols `push.v1` and `bearer.<the token in base64url>`, or an `Authorization` header from a client that is not a browser |

- `verifySession` and `verifyToken` are `push.VerifyFunc`s. Each returns the user and the end of their auth, for example the expiry of the session or the `exp` of a JWT. For a credential that it refuses, it returns `push.ErrUnauthenticated`.
- A browser cannot set the `Authorization` header on a WebSocket handshake. So the browser client offers the token as a protocol, and the server selects `push.v1`. The server does not send the token back.
- For a refused credential, the server opens the socket and closes it at once with `4004`. A page cannot read the status of a refused handshake, so a `401` looks like a network failure to the client.
- With the cookie, `SocketHandler` accepts only a page on the host of the request or on `Settings.OriginPatterns`. So a page on another site cannot open a socket with the cookie of the user.
- For another kind of handshake, write your own `push.AuthenticateFunc`.

## Tickets in Postgres

```go
db := stdlib.OpenDBFromPool(pool) // with pgx. store.NewPostgres takes a database/sql handle of any Postgres driver
tickets := store.NewPostgres(db, 30*time.Second)

// on a schedule, for example each minute
deleted, err := tickets.DeleteExpired(ctx)
```

- Add `store.PostgresSchema` to the migrations of your project. It creates the table `push_tickets`.
- `Redeem` deletes and reads a ticket in one statement, so two instances cannot both redeem it.
- The clock of the database decides when a ticket expires, so the clocks of the instances do not matter.
- `Redeem` refuses an expired ticket also before `DeleteExpired` deletes it. `DeleteExpired` only keeps the table small.

## Updates

```go
type Update struct {
	Topic     string
	Key       string
	Position  string
	CreatedAt time.Time
	Data      json.RawMessage
}
```

| Field | Rule |
| --- | --- |
| `Topic` | The name of the stream that a client subscribes to, for example `account-123` |
| `Position` | Must sort as text in the order of the updates of its topic. The server and the client compare positions as text. Pad numbers to a fixed width, for example a transaction ID and a sequence of 20 digits each |
| `Key` | In the send queue of a slow client, a new update replaces the older update with the same key. Set a key only when each update holds the full state of an entity. Leave it empty for updates that hold a change, for example the update for a domain event `MoneyDeposited`: then a slow client gets every update or a `4002` close |
| `CreatedAt` | The time of the change. The push latency metric counts from it |
| `Data` | The JSON that the client gets |

A source must not skip an event. With Postgres, read only the events of finished transactions: the events below `pg_snapshot_xmin(pg_current_snapshot())`. A transaction that commits late can otherwise add an event below a position that the source has passed.

## Replays

The server keeps the recent updates of each topic. A replay reads the recent updates first, and reads `History` only when they cannot answer:

| Case | Answer |
| --- | --- |
| The recent updates hold every update of the topic after the cursor | A replay from the recent updates, with no database call |
| The recent updates dropped an update of the topic after the cursor | `resync`. The recent updates still hold `MaxReplayUpdates` updates after the dropped one, so the gap is too large for any replay |
| The recent updates hold no update of the topic, or their oldest update is after the cursor | A `History` call. At most `MaxConcurrentReplays` calls run at the same time on one instance |

The recent updates are the updates that the server published since the instance started: at most `MaxReplayUpdates` for each topic, and `MaxRecentUpdates` over all topics. The server trusts the source: each topic must get every one of its updates, in position order. After a deploy, most clients reconnect within seconds, so most of their replays come from the recent updates.

A replay that waits longer than `ReplayTimeout` for a free `History` slot closes the connection with `1013`. The client then reconnects with backoff. So the replays of a reconnect storm wait in a queue, and the database gets at most `MaxConcurrentReplays` calls at the same time.

## Protocol

All messages are JSON text frames.

From the client:

| Message | Purpose |
| --- | --- |
| `{"type":"ping","id":7}` | Heartbeat. The server answers with a `pong` that has the same `id` |
| `{"type":"subscribe","topic":"account-123","after":"..."}` | Send the updates after the position, then the live updates. `after` is necessary |
| `{"type":"unsubscribe","topic":"account-123"}` | Stop the updates of the topic |

From the server:

| Message | Purpose |
| --- | --- |
| `{"type":"welcome","instance":"a","connection":"...","heartbeat_ms":25000,"auth_expires_at":"..."}` | The first message of each connection |
| `{"type":"pong","id":7}` | The answer to a `ping` |
| `{"type":"subscribed","topic":"account-123","replayed":3}` | The replayed updates and then the live updates follow |
| `{"type":"update","topic":"account-123","position":"...","data":{...}}` | One update |
| `{"type":"resync","topic":"account-123"}` | The server cannot replay the gap. Load a snapshot and subscribe again |
| `{"type":"error","topic":"account-123","code":"forbidden"}` | Codes: `forbidden`, `missing_after`, `replay_failed`, `bad_message`, `unknown_type` |

The socket URL takes these query parameters: `ticket` for `ticket.Redeemer`, `reconnect=1` on a reconnect, for the metrics, and `slow=1` when `Settings.SlowWriteDelay` allows slow mode. The server selects the protocol `push.v1` when the client offers it.

Close codes:

| Code | Reason | What the client must do |
| --- | --- | --- |
| `1008` | Too many messages from the client | Reconnect with backoff |
| `1009` | A client message is larger than `MaxMessageBytes` | Reconnect with backoff |
| `1012` | The instance drains | Wait a random time of up to a few seconds, then reconnect |
| `1013` | No `History` slot was free before `ReplayTimeout` | Reconnect with backoff |
| `4000` | The connection reached its maximum age | Wait a random time of up to 1 s, then reconnect |
| `4001` | The auth expired | Reconnect at once, with a new token for an API |
| `4002` | The send queue is full | Reconnect with backoff |
| `4003` | No message from the client for two heartbeat intervals | Reconnect with backoff |
| `4004` | `authenticate` refused the credentials of the handshake | Stop as signed out. Connect again only after the user signs in again |

## What a Browser Client Must Do

The npm package `@hpcsc/push` in [`browser/`](browser/README.md) does all of this. A client that you write yourself must do the same:

- Offer the protocol `push.v1`. For an API, also offer the bearer token as the protocol `bearer.<the token in base64url, with no padding>`, and get a valid token before each connect. With a session cookie, the browser sends the cookie by itself.
- On `4004`, stop as signed out, and connect again only after the user signs in again.
- Send a `ping` every `heartbeat_ms`. When a ping has no `pong` by the next ping, drop the socket and reconnect. The browser cannot see protocol ping frames, so the ping must be a message.
- Reconnect with exponential backoff and full jitter, with a maximum delay of about 30 s. Use the delays of the close code table.
- Treat a handshake that fails as a close, for example a 503 from an instance that is full or that drains. Reconnect with backoff.
- Reconnect at once when the browser goes online, and when the tab becomes visible.
- Load the snapshot of a topic, then subscribe with `after` set to the position of the snapshot.
- Keep a cursor for each topic: the position of the last update. Ignore an update whose position is not after the cursor. Subscribe with the cursor after each reconnect.
- On `resync`, load a new snapshot and subscribe again.

## Settings

`DefaultSettings` gives values for production. `NewServer` refuses settings that cannot work.

| Field | Default | Purpose |
| --- | --- | --- |
| `Instance` | empty | The name in the `welcome` message and in the logs |
| `HeartbeatInterval` | 25 s | The client ping interval. The server closes a connection with no message for two intervals |
| `AuthTTL` | 15 min | The longest auth of one connection. A shorter `Auth.ExpiresAt` wins |
| `MaxAge` | 30 min | The age at which a connection closes, minus a random value of up to 20 % |
| `SendQueueSize` | 256 | The messages that can wait for one connection |
| `MaxReplayUpdates` | 200 | The largest replay. A larger gap gets `resync`. The recent updates hold at most this number of updates for each topic |
| `MaxRecentUpdates` | 10,000 | The published updates, over all topics, that the server keeps for replays. 0 keeps none |
| `MaxConcurrentReplays` | 8 | The `History` calls that run at the same time on one instance |
| `ReplayTimeout` | 5 s | The longest time for one replay: the wait for a slot and the `History` call |
| `WriteTimeout` | 10 s | The longest time for one write to a socket |
| `MaxMessageBytes` | 4096 | The largest client message, in bytes |
| `MessagesPerSecond`, `MessageBurst` | 10, 20 | The rate limit for client messages |
| `MaxConnections` | 10,000 | The most sockets that `SocketHandler` keeps open at the same time. Above it, the handler answers 503 before it redeems the ticket. 0 turns the limit off |
| `DrainDelay` | 5 s | The wait between the failed health check and the first close |
| `DrainPeriod` | 10 s | The time over which a drain closes all connections |
| `OriginPatterns` | empty | The hosts, other than the host of the request, whose pages can open a socket |
| `SlowWriteDelay` | 0 | The wait before each message for a client that asks for slow mode with `slow=1`. Use it only in tests and demos |

Rules for the settings:

| Rule | Why |
| --- | --- |
| `MaxReplayUpdates` must be smaller than `SendQueueSize` | A replay goes into the send queue at once. `NewServer` checks this rule |
| `MaxReplayUpdates` must be larger than the updates of one topic during one snapshot load | Otherwise a client that loads a snapshot is behind again before it subscribes, and gets `resync` again and again |
| `HeartbeatInterval` must be shorter than the shortest idle timeout on the path | A proxy closes a quiet connection. AWS ALB and nginx use 60 s by default |
| `MaxConnections` times the memory of one connection must fit in the instance | A load test measured about 40 KB for each idle connection. Measure it with your own updates |
| `MaxRecentUpdates` times the size of an update must fit in the memory of the instance | The server keeps the encoded updates until newer updates replace them |
| `DrainDelay` must be longer than the time in which the load balancer sees a failed health check | Otherwise new connections arrive while the instance closes the old ones |

## Metrics

`server.Metrics()` returns an `expvar.Var` with these values:

| Value | What it counts |
| --- | --- |
| `connections_open` | Open connections now |
| `connections_opened`, `reconnects` | All connections since the start, and the ones with `reconnect=1` |
| `connections_refused` | Handshakes that `SocketHandler` refused because the instance was full |
| `connections_unauthenticated` | Sockets that `SocketHandler` closed with `4004`, because `authenticate` refused the credentials |
| `connections_closed` | Closes by cause, for example `server_4002`, `client_1001`, `write_failed` |
| `messages_sent`, `messages_replaced` | Messages written to sockets, and messages that a newer message with the same key replaced |
| `updates_replayed`, `resyncs` | Updates in replays, and `resync` answers |
| `replays_from_recent_updates`, `replays_from_history` | Replays that the recent updates answered, and replays that called `History` |
| `push_latency` | Messages by the time from `CreatedAt` to the socket write |
| `send_queue_longest` | The longest send queue now |

## How the Concepts Depend on Each Other

An arrow from A to B means that A uses B. A rounded box is an interface that a project implements. In the first diagram, the blue boxes come from the module, and the yellow boxes are your code.

### Packages

```mermaid
flowchart TB
    subgraph yours["Your service"]
        source["Source"]
        historyAdapter["History adapter"]
        accessAdapter["Access adapter"]
        authenticate["authenticate<br/>your session check"]
    end
    subgraph pushPkg["push"]
        server["Server"]
        settings["Settings"]
        update["Update"]
        history(["History"])
        access(["Access"])
        auth["Auth<br/>ErrUnauthenticated"]
    end
    subgraph ticketPkg["push/ticket"]
        handler["Handler<br/>issues a ticket"]
        redeemer["Redeemer<br/>authenticates a socket request"]
        store(["Store"])
    end
    subgraph ticketStorePkg["push/ticket/store"]
        postgres["NewPostgres"]
        memory["NewMemory"]
    end
    subgraph sendPkg["push/internal/send"]
        queue["Queue"]
    end
    subgraph recentPkg["push/internal/recent"]
        recentUpdates["Updates"]
    end

    source -->|Publish| server
    historyAdapter -->|implements| history
    accessAdapter -->|implements| access
    authenticate --> auth
    server --> settings
    server --> update
    server --> history
    server --> access
    server --> auth
    server -->|one for each connection| queue
    server -->|last updates for replays| recentUpdates
    history --> update
    handler --> store
    handler --> auth
    redeemer --> store
    redeemer --> auth
    store --> auth
    postgres -->|implements| store
    memory -->|implements| store

    classDef lib fill:#dbeafe,stroke:#1d4ed8,color:#111827
    classDef yours fill:#fef3c7,stroke:#b45309,color:#111827
    class server,settings,update,history,access,auth,handler,redeemer,store,postgres,memory,queue,recentUpdates lib
    class source,historyAdapter,accessAdapter,authenticate yours
```

Each arrow points down, and no arrow goes from `push` to `push/ticket`. `SocketHandler` takes a function that returns an `Auth`, and the project gives it `ticket.Redeemer`. So the server does not know about tickets, and a project with its own handshake gives its own function.

### Inside the `push` Package

```mermaid
flowchart LR
    server["Server<br/>connections of one instance"]
    topics["topics<br/>subscribers and recent updates of each topic"]
    connection["connection<br/>one socket"]
    client["client<br/>auth, reconnect, slow mode"]
    subscription["subscription<br/>cursor of one topic"]
    recent["recent.Updates<br/>last updates of each topic"]
    delivery["delivery<br/>an update and its frame"]
    message["serverMessage<br/>clientMessage, frame"]
    update["Update"]
    history(["History"])
    access(["Access"])
    queue["send.Queue"]

    server -->|publish, unsubscribeAll| topics
    server -->|close| connection
    topics -->|deliver| connection
    connection -->|subscribe, unsubscribe| topics
    topics -->|Add, After| recent
    topics -->|UpdatesAfter when the recent updates cannot answer| history
    topics -->|one for each published update| delivery
    connection --> client
    connection -->|CanSubscribe| access
    connection --> subscription
    connection --> queue
    connection --> message
    subscription --> delivery
    delivery --> update
    delivery --> message
```

- `Server`, `topics` and `connection` use the private fields and methods of each other, so they stay in one package.
- `topics` adds a new subscriber before it reads the replay, and it adds each published update to the recent updates before it sends the update to the subscribers. So a subscriber misses no update between the replay and the live updates.
- `topics` encodes each published update one time, as a `delivery`. Every subscription and the recent updates get the same `delivery`, so a fan-out to many connections encodes nothing again.
- A `subscription` puts the replay and the live updates of one topic in position order. Then the `connection` puts them in its send queue, and only its write loop writes to the socket.
- `Server`, `topics` and `connection` also read `Settings` and write `metrics`. These arrows are not in the diagram, because every part has them.

## Development

`task check` runs every check that CI runs: the Go lint, the Go tests, `govulncheck`, the unit tests and the end-to-end tests of the browser client, and a check that `docs/failures.md` and `docs/interactions.svg` match `docs/failure-map.html`. After a change to the failure map, run `task docs`. It needs Go, Node and Docker: `task test` starts Postgres on port 5443 for the tests of the Postgres ticket store, and `task db:stop` stops it.
