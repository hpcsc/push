import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { createConnection } from '../src/connection.js'
import type { ConnectionOptions, Snapshot, Status, TopicView } from '../src/connection.js'
import { createFakeServer } from './fake-server.js'

const welcome = {
  type: 'welcome',
  instance: 'a',
  connection: 'connection-1',
  heartbeat_ms: 1000,
  auth_expires_at: '2026-11-14T12:00:00Z',
}

beforeEach(() => {
  vi.useFakeTimers()
})

afterEach(() => {
  vi.restoreAllMocks()
  vi.useRealTimers()
})

function startConnection(options: Partial<ConnectionOptions> = {}) {
  const server = createFakeServer()
  const statuses: Status[] = []
  const connection = createConnection({
    url: '/api/ws',
    createSocket: server.createSocket,
    onStatus: (status) => statuses.push(status),
    ...options,
  })
  onTestFinished(() => connection.stop())
  connection.start()
  return { server, connection, statuses }
}

function createBoard(...positions: string[]) {
  const snapshots: Snapshot[] = []
  const applied: unknown[] = []
  const views: TopicView[] = []
  let loads = 0
  const handlers = {
    load: async () => ({ position: positions[Math.min(loads++, positions.length - 1)] ?? '0000' }),
    reset: (snapshot: Snapshot) => snapshots.push(snapshot),
    apply: (update: unknown) => applied.push(update),
    onState: (view: TopicView) => views.push(view),
  }
  return { handlers, snapshots, applied, views, loads: () => loads }
}

async function settle() {
  await vi.advanceTimersByTimeAsync(0)
}

describe('createConnection', () => {
  describe('start', () => {
    it('opens the socket at the URL with only the push protocol when it has no token function', async () => {
      const { server } = startConnection({ url: '/api/ws' })
      await settle()

      expect(server.latest().url.href).toBe('ws://localhost:8080/api/ws')
      expect(server.latest().protocols).toEqual(['push.v1'])
    })

    it('offers the token from the token function as a bearer protocol in base64url', async () => {
      const { server } = startConnection({ token: async () => '???~' })
      await settle()

      expect(server.latest().protocols).toEqual(['push.v1', 'bearer.Pz8_fg'])
    })

    it('stays signed out when the token function returns null', async () => {
      const { server, statuses } = startConnection({ token: async () => null })
      await settle()

      await vi.advanceTimersByTimeAsync(60_000)

      expect(server.sockets).toHaveLength(0)
      expect(statuses.at(-1)?.state).toBe('signed-out')
    })

    it('tries again after the first backoff of at most 500 ms when the token function fails', async () => {
      vi.spyOn(Math, 'random').mockReturnValue(1)
      let calls = 0
      const { server } = startConnection({
        token: async () => {
          calls++
          if (calls === 1) throw new Error('HTTP 502')
          return 'abc'
        },
      })
      await settle()

      await vi.advanceTimersByTimeAsync(499)
      expect(server.sockets).toHaveLength(0)
      await vi.advanceTimersByTimeAsync(1)
      expect(server.sockets).toHaveLength(1)
    })
  })

  describe('subscribe', () => {
    it('subscribes after the welcome with the position of the snapshot', async () => {
      const board = createBoard('0005')
      const { server, connection } = startConnection()
      connection.subscribe('board:red', board.handlers)
      await settle()

      server.latest().receive(welcome)
      await settle()

      expect(board.snapshots).toEqual([{ position: '0005' }])
      expect(server.latest().sent).toContainEqual({ type: 'subscribe', topic: 'board:red', after: '0005' })
    })

    it('marks the topic forbidden when the snapshot load fails with 403', async () => {
      const views: TopicView[] = []
      const { server, connection } = startConnection()
      connection.subscribe('board:red', {
        load: async () => {
          throw Object.assign(new Error('HTTP 403'), { status: 403 })
        },
        reset: () => {},
        apply: () => {},
        onState: (view) => views.push(view),
      })
      await settle()

      server.latest().receive(welcome)
      await settle()

      expect(views.at(-1)?.state).toBe('forbidden')
      expect(server.latest().sent.filter((message) => message.type === 'subscribe')).toEqual([])
    })

    it('marks the topic forbidden when the server refuses the subscription', async () => {
      const board = createBoard('0005')
      const { server, connection } = startConnection()
      connection.subscribe('board:red', board.handlers)
      await settle()
      server.latest().receive(welcome)
      await settle()

      server.latest().receive({ type: 'error', topic: 'board:red', code: 'forbidden' })

      expect(board.views.at(-1)?.state).toBe('forbidden')
    })
  })

  describe('updates', () => {
    it('applies only the updates after the cursor', async () => {
      const board = createBoard('0005')
      const { server, connection } = startConnection()
      connection.subscribe('board:red', board.handlers)
      await settle()
      server.latest().receive(welcome)
      await settle()
      server.latest().receive({ type: 'subscribed', topic: 'board:red', replayed: 0 })

      for (const [position, n] of [['0006', 6], ['0006', 6], ['0004', 4], ['0007', 7]] as const) {
        server.latest().receive({ type: 'update', topic: 'board:red', position, data: { n } })
      }

      expect(board.applied).toEqual([{ n: 6 }, { n: 7 }])
      expect(board.views.at(-1)).toEqual({ state: 'live', cursor: '0007', duplicates: 2 })
    })

    it('loads a new snapshot on resync and subscribes after its position', async () => {
      const board = createBoard('0005', '0009')
      const { server, connection } = startConnection()
      connection.subscribe('board:red', board.handlers)
      await settle()
      server.latest().receive(welcome)
      await settle()

      server.latest().receive({ type: 'resync', topic: 'board:red' })
      await settle()

      expect(board.snapshots).toEqual([{ position: '0005' }, { position: '0009' }])
      expect(server.latest().sent.at(-1)).toEqual({ type: 'subscribe', topic: 'board:red', after: '0009' })
    })

    it('ignores the updates of a topic after unsubscribe', async () => {
      const board = createBoard('0005')
      const { server, connection } = startConnection()
      connection.subscribe('board:red', board.handlers)
      await settle()
      server.latest().receive(welcome)
      await settle()

      connection.unsubscribe('board:red')
      server.latest().receive({ type: 'update', topic: 'board:red', position: '0006', data: { n: 6 } })

      expect(server.latest().sent.at(-1)).toEqual({ type: 'unsubscribe', topic: 'board:red' })
      expect(board.applied).toEqual([])
    })
  })

  describe('reconnect', () => {
    it.each([
      [4000, 1000],
      [1012, 3000],
      [4002, 500],
    ])('reconnects after the close code %i within %i ms', async (code, longestWait) => {
      vi.spyOn(Math, 'random').mockReturnValue(1)
      const { server } = startConnection()
      await settle()
      server.latest().receive(welcome)

      server.latest().closeFromServer(code)
      await vi.advanceTimersByTimeAsync(longestWait - 1)
      expect(server.sockets).toHaveLength(1)
      await vi.advanceTimersByTimeAsync(1)

      expect(server.sockets).toHaveLength(2)
      expect(server.latest().url.searchParams.get('reconnect')).toBe('1')
    })

    it.each([4001, 4005])('gets a new token and reconnects at once after the close code %i', async (code) => {
      let tokens = 0
      const { server } = startConnection({ token: async () => `token-${++tokens}` })
      await settle()
      server.latest().receive(welcome)

      server.latest().closeFromServer(code)
      await settle()

      expect(server.sockets).toHaveLength(2)
      expect(server.latest().protocols).toEqual(['push.v1', 'bearer.dG9rZW4tMg'])
    })

    it('stays signed out after the close code 4004', async () => {
      const { server, statuses } = startConnection()
      await settle()

      server.latest().closeFromServer(4004)
      await vi.advanceTimersByTimeAsync(60_000)

      expect(server.sockets).toHaveLength(1)
      expect(statuses.at(-1)?.state).toBe('signed-out')
    })

    it('reconnects at once when the browser comes online while it waits', async () => {
      vi.spyOn(Math, 'random').mockReturnValue(1)
      const { server } = startConnection()
      await settle()
      server.latest().receive(welcome)
      server.latest().closeFromServer(4002)

      window.dispatchEvent(new Event('online'))
      await settle()

      expect(server.sockets).toHaveLength(2)
    })

    it('subscribes again with its cursor after a reconnect, with no new snapshot', async () => {
      vi.spyOn(Math, 'random').mockReturnValue(1)
      const board = createBoard('0005')
      const { server, connection } = startConnection()
      connection.subscribe('board:red', board.handlers)
      await settle()
      server.latest().receive(welcome)
      await settle()
      server.latest().receive({ type: 'update', topic: 'board:red', position: '0007', data: { n: 7 } })

      server.latest().closeFromServer(1012)
      await vi.advanceTimersByTimeAsync(3000)
      server.latest().receive(welcome)
      await settle()

      expect(server.latest().sent).toContainEqual({ type: 'subscribe', topic: 'board:red', after: '0007' })
      expect(board.loads()).toBe(1)
    })
  })

  describe('heartbeat', () => {
    it('closes the socket with 4900 when a ping gets no pong, and reconnects', async () => {
      vi.spyOn(Math, 'random').mockReturnValue(1)
      const { server } = startConnection()
      await settle()
      const first = server.latest()
      first.receive({ ...welcome, heartbeat_ms: 1000 })

      await vi.advanceTimersByTimeAsync(1000)
      expect(first.sent).toContainEqual({ type: 'ping', id: 1 })
      await vi.advanceTimersByTimeAsync(1000)

      expect(first.closedWith).toEqual({ code: 4900, reason: 'no pong' })
      await vi.advanceTimersByTimeAsync(500)
      expect(server.sockets).toHaveLength(2)
    })

    it('keeps the socket open while each ping gets its pong', async () => {
      const { server } = startConnection()
      await settle()
      const socket = server.latest()
      socket.receive({ ...welcome, heartbeat_ms: 1000 })

      for (const id of [1, 2, 3]) {
        await vi.advanceTimersByTimeAsync(1000)
        socket.receive({ type: 'pong', id })
      }
      await vi.advanceTimersByTimeAsync(1000)

      expect(socket.closedWith).toBeNull()
      expect(socket.sent.filter((message) => message.type === 'ping')).toHaveLength(4)
    })
  })

  describe('build', () => {
    it('gives the build of the server to onBuildChanged when it differs from the build of the page', async () => {
      const builds: string[] = []
      const { server } = startConnection({ build: 'b1', onBuildChanged: (build) => builds.push(build) })
      await settle()

      server.latest().receive({ ...welcome, build: 'b2' })

      expect(builds).toEqual(['b2'])
    })

    it.each([
      ['the server runs the build of the page', 'b1', 'b1'],
      ['the server names no build', 'b1', undefined],
      ['the page has no build', undefined, 'b2'],
    ])('does not call onBuildChanged when %s', async (_, pageBuild, serverBuild) => {
      const builds: string[] = []
      const { server } = startConnection({ build: pageBuild, onBuildChanged: (build) => builds.push(build) })
      await settle()

      server.latest().receive({ ...welcome, build: serverBuild })

      expect(builds).toEqual([])
    })
  })

  describe('stop', () => {
    it('closes the socket with 1000 and does not reconnect', async () => {
      const { server, connection } = startConnection()
      await settle()
      server.latest().receive(welcome)

      connection.stop()
      await vi.advanceTimersByTimeAsync(60_000)

      expect(server.latest().closedWith).toEqual({ code: 1000, reason: 'stopped' })
      expect(server.sockets).toHaveLength(1)
    })
  })
})
