import type { Socket } from '../src/connection.js'

export interface FakeSocket extends Socket {
  readonly url: URL
  readonly protocols: string[]
  readyState: number
  /** The messages that the client sent, parsed. */
  readonly sent: Record<string, unknown>[]
  closedWith: { code?: number; reason?: string } | null
  /** Delivers a message from the server to the client. */
  receive(message: object): void
  /** Closes the socket from the server side, as the browser reports it to the client. */
  closeFromServer(code: number, reason?: string): void
}

export function createFakeServer() {
  const sockets: FakeSocket[] = []

  function createSocket(url: string, protocols: string[]): Socket {
    const messageListeners: ((message: { data: unknown }) => void)[] = []
    const closeListeners: ((close: { code: number; reason: string }) => void)[] = []

    const socket: FakeSocket = {
      url: new URL(url),
      protocols,
      readyState: 1,
      sent: [],
      closedWith: null,
      send(data: string) {
        socket.sent.push(JSON.parse(data) as Record<string, unknown>)
      },
      close(code?: number, reason?: string) {
        socket.closedWith = { code, reason }
        socket.readyState = 3
      },
      addEventListener(type: 'message' | 'close', listener: (value: never) => void) {
        if (type === 'message') messageListeners.push(listener as (message: { data: unknown }) => void)
        else closeListeners.push(listener as (close: { code: number; reason: string }) => void)
      },
      receive(message: object) {
        for (const listener of messageListeners) listener({ data: JSON.stringify(message) })
      },
      closeFromServer(code: number, reason = '') {
        socket.readyState = 3
        for (const listener of closeListeners) listener({ code, reason })
      },
    }

    sockets.push(socket)
    return socket
  }

  function latest() {
    const socket = sockets.at(-1)
    if (!socket) throw new Error('the client opened no socket')
    return socket
  }

  return { sockets, createSocket, latest }
}
