/**
 * Returns a ticket function that asks the endpoint for a ticket with POST. A 401 answer means that the user is
 * signed out. For a header that changes, for example a bearer token that the app refreshes, write your own
 * ticket function instead.
 */
export function ticketEndpoint(url: string, init: RequestInit = {}): () => Promise<string | null> {
  return async () => {
    const response = await fetch(url, { ...init, method: 'POST' })
    if (response.status === 401) return null
    if (!response.ok) throw new Error(`HTTP ${response.status}`)

    const body = (await response.json()) as { ticket: string }
    return body.ticket
  }
}
