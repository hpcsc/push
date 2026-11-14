import { act, renderHook } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, onTestFinished, vi } from 'vitest'
import { createConnection } from '../src/connection.js'
import { useTopic } from '../src/react.js'
import { createFakeServer } from './fake-server.js'

interface Counter {
  position: string
  count: number
}

const welcome = { type: 'welcome', instance: 'a', connection: 'connection-1', heartbeat_ms: 25_000 }

beforeEach(() => {
  vi.useFakeTimers()
})

afterEach(() => {
  vi.useRealTimers()
})

function startCounter() {
  const server = createFakeServer()
  const connection = createConnection({ url: '/api/ws', ticket: async () => 'ticket-1', createSocket: server.createSocket })
  onTestFinished(() => connection.stop())

  const hook = renderHook(() =>
    useTopic<Counter, { count: number }>(connection, 'counter:1', {
      load: async () => ({ position: '0005', count: 1 }),
      apply: (value, update) => ({ ...value, count: update.count }),
    }),
  )
  connection.start()
  return { server, hook }
}

async function settle() {
  await act(() => vi.advanceTimersByTimeAsync(0))
}

describe('useTopic', () => {
  it('returns the snapshot, then the value after each update', async () => {
    const { server, hook } = startCounter()
    await settle()
    act(() => server.latest().receive(welcome))
    await settle()
    expect(hook.result.current).toEqual({ value: { position: '0005', count: 1 }, state: 'subscribing' })

    act(() => {
      server.latest().receive({ type: 'subscribed', topic: 'counter:1', replayed: 0 })
      server.latest().receive({ type: 'update', topic: 'counter:1', position: '0006', data: { count: 2 } })
    })

    expect(hook.result.current).toEqual({ value: { position: '0005', count: 2 }, state: 'live' })
  })

  it('unsubscribes when the component unmounts', async () => {
    const { server, hook } = startCounter()
    await settle()
    act(() => server.latest().receive(welcome))
    await settle()

    hook.unmount()

    expect(server.latest().sent.at(-1)).toEqual({ type: 'unsubscribe', topic: 'counter:1' })
  })
})
