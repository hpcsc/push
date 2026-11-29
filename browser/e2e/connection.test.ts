import { describe, expect, it, onTestFinished, vi } from 'vitest'
import { createConnection } from '../src/index.js'
import type { Connection, ConnectionOptions, Socket, Status, TopicView } from '../src/index.js'
import { startServer } from './server.js'
import type { Counter } from './server.js'

type Server = Awaited<ReturnType<typeof startServer>>

/** Connects with the bearer token, which the test server takes as the name of the user. */
function connect(server: Server, token: string) {
  return open({ url: server.socketURL, token: async () => token })
}

/** Connects with the session cookie, which the test server takes as the name of the user, or with no cookie. */
function connectWithCookie(server: Server, session?: string) {
  const headers: Record<string, string> = session === undefined ? {} : { Cookie: `session=${session}` }
  return open({
    url: server.cookieSocketURL,
    // the WebSocket of Node takes headers, so the test can send the cookie that a browser sends by itself
    createSocket: (url, protocols): Socket => new WebSocket(url, { protocols, headers } as unknown as string[]),
  })
}

function open(options: Pick<ConnectionOptions, 'url' | 'token' | 'createSocket' | 'build' | 'onBuildChanged'>) {
  const statuses: Status[] = []
  const logs: string[] = []
  const connection = createConnection({
    ...options,
    onStatus: (status) => statuses.push(status),
    onLog: (text) => logs.push(text),
  })
  onTestFinished(() => connection.stop())
  return { connection, statuses, logs }
}

function watchCounter(connection: Connection, server: Server, topic: string) {
  const snapshots: Counter[] = []
  const counts: number[] = []
  const views: TopicView[] = []
  connection.subscribe<Counter, { count: number }>(topic, {
    load: () => server.snapshot(topic),
    reset: (snapshot) => snapshots.push(snapshot),
    apply: (update) => counts.push(update.count),
    onState: (view) => views.push(view),
  })
  return { snapshots, counts, views, state: () => views.at(-1)?.state }
}

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms))

describe('createConnection against the Go server', () => {
  it('gets the snapshot of a topic and then each live update', async () => {
    const server = await startServer()
    await server.publish('counter:1', 2)
    const { connection } = connect(server, 'alice')
    const counter = watchCounter(connection, server, 'counter:1')

    connection.start()
    await vi.waitFor(() => expect(counter.state()).toBe('live'))
    await server.publish('counter:1', 3)

    await vi.waitFor(() => expect(counter.counts).toEqual([3, 4, 5]))
    expect(counter.snapshots.map((snapshot) => snapshot.count)).toEqual([2])
  })

  it('replays the updates that it missed while it was disconnected, with no new snapshot', async () => {
    const server = await startServer()
    const { connection, logs } = connect(server, 'alice')
    const counter = watchCounter(connection, server, 'counter:1')
    connection.start()
    await vi.waitFor(() => expect(counter.state()).toBe('live'))
    await server.publish('counter:1')
    await vi.waitFor(() => expect(counter.counts).toEqual([1]))

    connection.stop()
    await server.publish('counter:1', 3)
    connection.start()

    await vi.waitFor(() => expect(counter.counts).toEqual([1, 2, 3, 4]))
    expect(logs).toContain('counter:1: live after 3 replayed updates')
    expect(counter.snapshots).toHaveLength(1)
  })

  it('loses no update and repeats none when the server closes connections at their maximum age', async () => {
    const server = await startServer('-max-age', '1s')
    const { connection, statuses } = connect(server, 'alice')
    const counter = watchCounter(connection, server, 'counter:1')
    connection.start()
    await vi.waitFor(() => expect(counter.state()).toBe('live'))

    for (let n = 0; n < 60; n++) {
      await server.publish('counter:1')
      await sleep(50)
    }

    const published = Array.from({ length: 60 }, (_, index) => index + 1)
    await vi.waitFor(() => expect(counter.counts).toEqual(published), { timeout: 5000 })
    const connectionIDs = new Set(statuses.map((status) => status.connectionID).filter((id) => id !== null))
    expect(connectionIDs.size).toBeGreaterThan(1)
  })

  it('loads a new snapshot when the gap is larger than the largest replay', async () => {
    const server = await startServer('-max-replay-updates', '2')
    const { connection } = connect(server, 'alice')
    const counter = watchCounter(connection, server, 'counter:1')
    connection.start()
    await vi.waitFor(() => expect(counter.state()).toBe('live'))

    connection.stop()
    await server.publish('counter:1', 5)
    connection.start()

    await vi.waitFor(() => expect(counter.snapshots.map((snapshot) => snapshot.count)).toEqual([0, 5]))
    await vi.waitFor(() => expect(counter.state()).toBe('live'))
    expect(counter.counts).toEqual([])
  })

  it('keeps the connection open while its pings get pongs', async () => {
    const server = await startServer('-heartbeat', '200ms')
    const { connection, statuses, logs } = connect(server, 'alice')
    connection.start()
    await vi.waitFor(() => expect(statuses.at(-1)?.state).toBe('connected'))
    const connectionID = statuses.at(-1)?.connectionID

    await sleep(1500)

    expect(statuses.at(-1)).toMatchObject({ state: 'connected', connectionID })
    expect(statuses.at(-1)?.rttMs).not.toBeNull()
    expect(logs.filter((text) => text.startsWith('closed with'))).toEqual([])
  })

  it('marks a topic forbidden when the server refuses the subscription', async () => {
    const server = await startServer()
    const { connection } = connect(server, 'alice')
    const secret = watchCounter(connection, server, 'secret:1')

    connection.start()

    await vi.waitFor(() => expect(secret.state()).toBe('forbidden'))
  })

  it('stays signed out when the server refuses the token', async () => {
    const server = await startServer()
    const { connection, statuses, logs } = connect(server, 'revoked')

    connection.start()

    await vi.waitFor(() => expect(statuses.at(-1)?.state).toBe('signed-out'))
    expect(logs).toContain('closed with 4004 (unauthenticated: the user must sign in again): sign in first')
  })

  it('reconnects when the server revokes the auth, and stops as signed out when the server refuses the token', async () => {
    const server = await startServer()
    let token = 'alice'
    const { connection, statuses, logs } = open({ url: server.socketURL, token: async () => token })
    connection.start()
    await vi.waitFor(() => expect(statuses.at(-1)?.state).toBe('connected'))

    token = 'revoked'
    await server.revokeAuth('alice')

    await vi.waitFor(() => expect(statuses.at(-1)?.state).toBe('signed-out'))
    expect(logs).toContain('closed with 4005 (auth revoked): auth revoked')
  })

  it('gives the build of the server to the page when it differs from the build of the page', async () => {
    const server = await startServer('-build', 'b2')
    const builds: string[] = []
    const { connection } = open({
      url: server.socketURL,
      token: async () => 'alice',
      build: 'b1',
      onBuildChanged: (build) => builds.push(build),
    })

    connection.start()

    await vi.waitFor(() => expect(builds).toEqual(['b2']))
  })

  it('gets the live updates of a topic with the session cookie and no token', async () => {
    const server = await startServer()
    const { connection } = connectWithCookie(server, 'alice')
    const counter = watchCounter(connection, server, 'counter:1')

    connection.start()
    await vi.waitFor(() => expect(counter.state()).toBe('live'))
    await server.publish('counter:1', 2)

    await vi.waitFor(() => expect(counter.counts).toEqual([1, 2]))
  })

  it('stays signed out when the socket has no session cookie', async () => {
    const server = await startServer()
    const { connection, statuses } = connectWithCookie(server)

    connection.start()

    await vi.waitFor(() => expect(statuses.at(-1)?.state).toBe('signed-out'))
  })
})
