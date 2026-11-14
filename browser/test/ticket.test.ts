import { afterEach, describe, expect, it, vi } from 'vitest'
import { ticketEndpoint } from '../src/ticket.js'

afterEach(() => {
  vi.unstubAllGlobals()
})

function stubFetch(status: number, body: object = {}) {
  const requests: { url: string; init: RequestInit }[] = []
  vi.stubGlobal('fetch', async (url: string, init: RequestInit) => {
    requests.push({ url, init })
    return new Response(JSON.stringify(body), { status })
  })
  return requests
}

describe('ticketEndpoint', () => {
  it('returns the ticket that the endpoint answers to a POST', async () => {
    const requests = stubFetch(200, { ticket: 'abc' })

    const ticket = await ticketEndpoint('/api/push/tickets', { headers: { Authorization: 'Bearer token-1' } })()

    expect(ticket).toBe('abc')
    expect(requests).toEqual([
      { url: '/api/push/tickets', init: { method: 'POST', headers: { Authorization: 'Bearer token-1' } } },
    ])
  })

  it('returns null when the endpoint answers 401', async () => {
    stubFetch(401)

    const ticket = await ticketEndpoint('/api/push/tickets')()

    expect(ticket).toBeNull()
  })

  it('throws when the endpoint answers 500', async () => {
    stubFetch(500)

    await expect(ticketEndpoint('/api/push/tickets')()).rejects.toThrow('HTTP 500')
  })
})
