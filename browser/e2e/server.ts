import { spawn } from 'node:child_process'
import { createInterface } from 'node:readline'
import { inject, onTestFinished } from 'vitest'

export interface Counter {
  position: string
  count: number
}

/** Starts a process of the Go test server with the flags, and stops it when the test ends. */
export async function startServer(...flags: string[]) {
  const serverProcess = spawn(inject('serverBinary'), flags, { stdio: ['ignore', 'pipe', 'inherit'] })
  onTestFinished(() => {
    serverProcess.kill('SIGTERM')
  })

  const lines = createInterface({ input: serverProcess.stdout })
  const [line] = await Promise.race([
    new Promise<string[]>((resolve) => lines.once('line', (first: string) => resolve([first]))),
    new Promise<never>((_, reject) => serverProcess.once('exit', (code) => reject(new Error(`the server stopped with ${code}`)))),
  ])
  const url = /^listening on (http:\/\/\S+)$/.exec(line ?? '')?.[1]
  if (!url) throw new Error(`the server printed an unknown line: ${line}`)

  return {
    url,
    /** Authenticates a socket by its bearer token. */
    socketURL: `${url.replace(/^http/, 'ws')}/ws`,
    /** Authenticates a socket by its session cookie. */
    cookieSocketURL: `${url.replace(/^http/, 'ws')}/cookie/ws`,

    async publish(topic: string, count = 1) {
      const response = await fetch(`${url}/topics/${encodeURIComponent(topic)}/updates?count=${count}`, { method: 'POST' })
      if (!response.ok) throw new Error(`publish: HTTP ${response.status}`)
    },

    async revokeAuth(user: string) {
      const response = await fetch(`${url}/users/${encodeURIComponent(user)}/revoke`, { method: 'POST' })
      if (!response.ok) throw new Error(`revoke auth: HTTP ${response.status}`)
    },

    async snapshot(topic: string): Promise<Counter> {
      const response = await fetch(`${url}/topics/${encodeURIComponent(topic)}`)
      if (!response.ok) throw new Error(`snapshot: HTTP ${response.status}`)
      return (await response.json()) as Counter
    },
  }
}
