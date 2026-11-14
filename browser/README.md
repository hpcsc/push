# @hpcsc/push

The browser client for the push protocol of the Go module [`github.com/hpcsc/push`](../README.md). It does the work that the protocol asks of a browser client:

- It gets a one-time ticket before each connect.
- It sends a ping at each heartbeat, and drops a socket that gives no pong.
- It reconnects with exponential backoff and full jitter, and uses the delay of each close code.
- It reconnects at once when the browser goes online, and when the tab becomes visible.
- It loads the snapshot of each topic and keeps a cursor. It ignores an update at or before the cursor, and loads a new snapshot on `resync`.

## Use

```ts
import { createConnection, ticketEndpoint } from '@hpcsc/push'

const connection = createConnection({
  url: '/api/ws',
  ticket: ticketEndpoint('/api/push/tickets'),
  onStatus: (status) => showStatus(status),
})

connection.subscribe('account-123', {
  load: () => getJSON('/api/accounts/123'),
  reset: (snapshot) => setAccount(snapshot),
  apply: (update) => setAccount((account) => applyUpdate(account, update)),
})

connection.start()
```

Create one connection for the app, and call `start` after the user signs in. The connection stops by itself when the ticket function returns `null`, and `start` starts it again.

## React

```tsx
import { useTopic } from '@hpcsc/push/react'

function Account({ id }: { id: string }) {
  const { value, state } = useTopic(connection, `account-${id}`, {
    load: () => getJSON(`/api/accounts/${id}`),
    apply: (account, update) => applyUpdate(account, update),
  })

  if (value === null) return <p>{state}</p>
  return <Balance account={value} />
}
```

`useTopic` subscribes while the component is mounted. `value` is the snapshot with every update after it, and `null` before the first snapshot. `apply` must return a new value and not change the value that it gets.

## Options

| Option | Purpose |
| --- | --- |
| `url` | The WebSocket endpoint. A relative URL resolves against the page |
| `ticket` | Returns a one-time ticket, or `null` when the user is signed out. A thrown error makes the connection try again later. `ticketEndpoint(url, init)` sends a POST and treats a 401 as signed out. For a bearer token that the app refreshes, write your own function |
| `createSocket` | Creates the socket. The default is `new WebSocket(url)`. Tests and demos can give a fake socket, or a socket that simulates a bad network |
| `onStatus` | Gets the `Status` of the connection at each change |
| `onLog` | Gets a line of text for each step, for a debug log |

## Topic Handlers

| Handler | Purpose |
| --- | --- |
| `load` | Returns the snapshot: the state of the topic, with `position`, the position of the last update in that state. Throw an error with `status: 403` when the user cannot read the topic |
| `reset` | Gets each snapshot: the first one, and each new one after `resync` |
| `apply` | Gets the data of each update after the snapshot, in position order, one time each |
| `onState` | Gets the `TopicView`: the state of the topic, the cursor, and the number of duplicates that the connection ignored |

A connection holds one subscription for each topic. A second `subscribe` to a topic replaces the first, so use one `useTopic` for each topic.

## States

| Connection state | Meaning |
| --- | --- |
| `idle` | Not started |
| `connecting` | It asks for a ticket, or opens the socket |
| `connected` | The server sent `welcome` |
| `waiting` | It waits for the next try. `Status.retryAt` gives the time |
| `signed-out` | The ticket function returned `null`. Call `start` after the user signs in |
| `stopped` | `stop` closed the connection |

| Topic state | Meaning |
| --- | --- |
| `idle` | It waits for the connection |
| `loading` | It loads the snapshot |
| `subscribing` | It sent `subscribe` and waits for `subscribed` |
| `live` | It gets the updates of the topic |
| `forbidden` | The user cannot read the topic |

## Development

```sh
npm ci
npm run typecheck
npm test
npm run build
npm run test:e2e
```

`npm test` runs the unit tests against a fake socket. `npm run test:e2e` needs Go: it builds the test server in `e2e/server`, a push server with in-memory topics, and runs the client against it over real WebSockets. `task browser:check` and `task browser:e2e` in the root of the repository do the same. The package is not on the npm registry yet.
