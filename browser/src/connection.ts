export type ConnectionState = 'idle' | 'connecting' | 'connected' | 'waiting' | 'stopped' | 'signed-out'

export type TopicState = 'idle' | 'loading' | 'subscribing' | 'live' | 'forbidden'

export interface Status {
  state: ConnectionState
  /** The tries since the last connection that stayed up for 10 s. */
  attempt: number
  /** The time of the next try, in milliseconds since the epoch, while the state is waiting. */
  retryAt: number | null
  instance: string | null
  connectionID: string | null
  lastClose: string | null
  rttMs: number | null
  authExpiresAt: string | null
}

export interface TopicView {
  state: TopicState
  cursor: string | null
  /** The updates that arrived again, at or before the cursor, and that the connection ignored. */
  duplicates: number
}

/** The state of a topic, and the position of the last update in that state. */
export interface Snapshot {
  position: string
}

export interface TopicHandlers<S extends Snapshot = Snapshot, U = unknown> {
  /** Throw an error with a status of 403 when the user cannot read the topic. */
  load: () => Promise<S>
  reset: (snapshot: S) => void
  /** Gets the data of each update after the snapshot, in position order. */
  apply: (update: U) => void
  onState?: (view: TopicView) => void
}

/** The part of the browser WebSocket that the connection uses. */
export interface Socket {
  readonly readyState: number
  send(data: string): void
  close(code?: number, reason?: string): void
  addEventListener(type: 'message', listener: (message: { data: unknown }) => void): void
  addEventListener(type: 'close', listener: (close: { code: number; reason: string }) => void): void
}

export interface ConnectionOptions {
  /** The WebSocket endpoint, for example /api/ws. A relative URL resolves against the page. */
  url: string
  /**
   * Returns the bearer token of the user, or null when the user is signed out. A thrown error makes the connection try
   * again later. Leave it out when the server renders the page on the same site as the socket: the browser then sends
   * the session cookie.
   */
  token?: () => Promise<string | null>
  createSocket?: (url: string, protocols: string[]) => Socket
  build?: string
  /**
   * Gets the build of the server when it differs from the build of the page. During a rolling deploy, the build of the
   * server can be older than the build of the page, so a reload at once can load an old page.
   */
  onBuildChanged?: (build: string) => void
  onStatus?: (status: Status) => void
  onLog?: (text: string) => void
}

export interface Connection {
  start(): void
  stop(): void
  /** A connection holds one subscription for each topic. A second subscribe to a topic replaces the first. */
  subscribe<S extends Snapshot, U>(topic: string, handlers: TopicHandlers<S, U>): void
  unsubscribe(topic: string): void
}

interface Subscription {
  topic: string
  handlers: TopicHandlers<Snapshot, unknown>
  cursor: string | null
  state: TopicState
  generation: number
  duplicates: number
}

interface ServerMessage {
  type: string
  id?: number
  topic?: string
  position?: string
  data?: unknown
  replayed?: number
  code?: string
  instance?: string
  build?: string
  connection?: string
  heartbeat_ms?: number
  auth_expires_at?: string
}

const openState = 1
const noPong = 4900
const protocol = 'push.v1'

const serverClose = {
  serviceRestart: 1012,
  maxAge: 4000,
  authExpired: 4001,
  unauthenticated: 4004,
  authRevoked: 4005,
}

const closeMeanings = new Map<number, string>([
  [1000, 'normal close'],
  [1001, 'going away'],
  [1006, 'no close frame: the network or the server failed'],
  [1008, 'policy violation: too many messages'],
  [1009, 'message too big'],
  [1011, 'server error'],
  [1012, 'server restart: the instance drains'],
  [1013, 'try again later: no replay slot'],
  [4000, 'the connection reached its maximum age'],
  [4001, 'auth expired'],
  [4002, 'send queue full: the client reads too slowly'],
  [4003, 'heartbeat missed'],
  [4004, 'unauthenticated: the user must sign in again'],
  [4005, 'auth revoked'],
  [noPong, 'client: no pong'],
])

const backoffBase = 500
const backoffMax = 30_000
const healthyAfter = 10_000
const loadRetryDelay = 2000

export function createConnection(options: ConnectionOptions): Connection {
  const createSocket = options.createSocket ?? ((url: string, protocols: string[]): Socket => new WebSocket(url, protocols))
  const onStatus = options.onStatus ?? (() => {})
  const onBuildChanged = options.onBuildChanged ?? (() => {})
  const log = options.onLog ?? (() => {})

  const topics = new Map<string, Subscription>()
  const details = {
    instance: null as string | null,
    connectionID: null as string | null,
    lastClose: null as string | null,
    rttMs: null as number | null,
    authExpiresAt: null as string | null,
  }

  let state: ConnectionState = 'idle'
  let socket: Socket | null = null
  let attempt = 0
  let connectedBefore = false
  let retryTimer: ReturnType<typeof setTimeout> | undefined
  let retryAt: number | null = null
  let healthyTimer: ReturnType<typeof setTimeout> | undefined
  let heartbeatTimer: ReturnType<typeof setInterval> | undefined
  let heartbeatMs = 25_000
  let pingID = 0
  let pendingPing: { id: number; sentAt: number } | null = null
  let browserListeners: AbortController | null = null

  function start() {
    if (state === 'connecting' || state === 'connected' || state === 'waiting') return
    listenToBrowser()
    state = 'idle'
    void connect()
  }

  function stop() {
    setState('stopped')
    clearRetry()
    disconnected()
    browserListeners?.abort()
    browserListeners = null
    const current = socket
    socket = null
    current?.close(1000, 'stopped')
  }

  function subscribe<S extends Snapshot, U>(topic: string, handlers: TopicHandlers<S, U>) {
    const previous = topics.get(topic)
    if (previous) previous.generation++

    const subscription: Subscription = {
      topic,
      handlers: handlers as unknown as TopicHandlers<Snapshot, unknown>,
      cursor: null,
      state: 'idle',
      generation: 0,
      duplicates: 0,
    }
    topics.set(topic, subscription)
    notifyTopic(subscription)
    if (state === 'connected') void sync(subscription)
  }

  function unsubscribe(topic: string) {
    const subscription = topics.get(topic)
    if (!subscription) return
    topics.delete(topic)
    subscription.generation++
    send({ type: 'unsubscribe', topic })
  }

  function listenToBrowser() {
    if (browserListeners || typeof window === 'undefined') return
    browserListeners = new AbortController()
    const { signal } = browserListeners

    window.addEventListener('online', () => reconnectNow('the browser is online'), { signal })
    window.addEventListener('offline', () => log('the browser is offline'), { signal })
    document.addEventListener(
      'visibilitychange',
      () => {
        if (document.visibilityState !== 'visible') return
        if (state === 'waiting') reconnectNow('the tab is visible')
        else if (state === 'connected' && !pendingPing) ping()
      },
      { signal },
    )
  }

  async function connect() {
    clearRetry()
    if (state === 'stopped' || state === 'signed-out') return
    setState('connecting')

    const protocols = [protocol]
    if (options.token) {
      let token: string | null
      try {
        token = await options.token()
      } catch (error) {
        log(`token request failed: ${messageOf(error)}`)
        return retryLater(backoff())
      }

      if (state !== 'connecting') return
      if (token === null) {
        log('the user is signed out: no reconnect')
        return setState('signed-out')
      }
      // a browser cannot set the Authorization header on a WebSocket handshake, so the token goes as a protocol
      protocols.push(`bearer.${base64url(token)}`)
    }

    const url = socketURL(options.url)
    if (connectedBefore) url.searchParams.set('reconnect', '1')

    const current = createSocket(url.toString(), protocols)
    socket = current
    current.addEventListener('message', (message) => {
      if (current === socket) receive(message.data)
    })
    current.addEventListener('close', (close) => {
      if (current === socket) closed(close)
    })
  }

  function receive(data: unknown) {
    const message = JSON.parse(String(data)) as ServerMessage
    switch (message.type) {
      case 'welcome':
        return welcome(message)
      case 'pong':
        return pong(message)
      case 'subscribed':
        return subscribed(message)
      case 'unsubscribed':
        return
      case 'update':
        return update(message)
      case 'resync':
        return resync(message)
      case 'error':
        return error(message)
      default:
        log(`unknown message type: ${message.type}`)
    }
  }

  function welcome(message: ServerMessage) {
    connectedBefore = true
    heartbeatMs = message.heartbeat_ms ?? heartbeatMs
    details.instance = message.instance ?? null
    details.connectionID = message.connection ?? null
    details.authExpiresAt = message.auth_expires_at ?? null
    setState('connected')
    log(`connected to instance ${message.instance} as connection ${message.connection}`)
    if (options.build !== undefined && message.build !== undefined && message.build !== options.build) {
      log(`the server runs the build ${message.build}, and the page has the build ${options.build}`)
      onBuildChanged(message.build)
    }

    startHeartbeat()
    clearTimeout(healthyTimer)
    healthyTimer = setTimeout(() => {
      attempt = 0
      emitStatus()
    }, healthyAfter)

    for (const subscription of topics.values()) void sync(subscription)
  }

  async function sync(subscription: Subscription) {
    if (subscription.state === 'forbidden') return
    const generation = ++subscription.generation

    if (subscription.cursor === null) {
      setTopicState(subscription, 'loading')
      let snapshot: Snapshot
      try {
        snapshot = await subscription.handlers.load()
      } catch (failure) {
        if (generation !== subscription.generation) return
        if (statusOf(failure) === 403) {
          log(`${subscription.topic}: the user cannot read the topic`)
          return setTopicState(subscription, 'forbidden')
        }
        log(`${subscription.topic}: snapshot failed (${messageOf(failure)}); try again in ${loadRetryDelay / 1000} s`)
        setTopicState(subscription, 'idle')
        setTimeout(() => {
          if (generation === subscription.generation && state === 'connected') void sync(subscription)
        }, loadRetryDelay)
        return
      }

      if (generation !== subscription.generation) return
      subscription.handlers.reset(snapshot)
      subscription.cursor = snapshot.position
      log(`${subscription.topic}: snapshot at position ${snapshot.position}`)
    }

    if (state !== 'connected') return
    setTopicState(subscription, 'subscribing')
    send({ type: 'subscribe', topic: subscription.topic, after: subscription.cursor })
  }

  function subscribed(message: ServerMessage) {
    const subscription = topicOf(message)
    if (!subscription) return
    setTopicState(subscription, 'live')
    log(`${subscription.topic}: live after ${message.replayed} replayed updates`)
  }

  function update(message: ServerMessage) {
    const subscription = topicOf(message)
    if (!subscription || subscription.cursor === null || message.position === undefined) return

    if (message.position <= subscription.cursor) {
      subscription.duplicates++
      return notifyTopic(subscription)
    }

    subscription.cursor = message.position
    subscription.handlers.apply(message.data)
    notifyTopic(subscription)
  }

  function resync(message: ServerMessage) {
    const subscription = topicOf(message)
    if (!subscription) return
    log(`${subscription.topic}: the server cannot replay the gap; load a new snapshot`)
    subscription.cursor = null
    void sync(subscription)
  }

  function error(message: ServerMessage) {
    const subscription = topicOf(message)
    if (subscription && message.code === 'forbidden') {
      log(`${subscription.topic}: the server refused the subscription`)
      return setTopicState(subscription, 'forbidden')
    }
    log(`server error ${message.code}${message.topic ? ` for ${message.topic}` : ''}`)
  }

  function startHeartbeat() {
    stopHeartbeat()
    heartbeatTimer = setInterval(beat, heartbeatMs)
  }

  function stopHeartbeat() {
    clearInterval(heartbeatTimer)
    heartbeatTimer = undefined
    pendingPing = null
  }

  function beat() {
    if (!pendingPing) return ping()

    if (Date.now() - pendingPing.sentAt >= heartbeatMs - 100) {
      log(`no pong in ${heartbeatMs} ms: the connection is dead`)
      abandon(noPong, 'no pong')
      retryLater(backoff())
    }
  }

  function ping() {
    pendingPing = { id: ++pingID, sentAt: Date.now() }
    send({ type: 'ping', id: pendingPing.id })
  }

  function pong(message: ServerMessage) {
    if (!pendingPing || pendingPing.id !== message.id) return
    details.rttMs = Date.now() - pendingPing.sentAt
    pendingPing = null
    emitStatus()
  }

  function abandon(code: number, reason: string) {
    const current = socket
    socket = null
    disconnected()
    details.lastClose = `${code} ${closeMeaning(code)}`
    current?.close(code, reason)
  }

  function closed(close: { code: number; reason: string }) {
    socket = null
    disconnected()

    const meaning = closeMeaning(close.code)
    details.lastClose = `${close.code} ${meaning}`
    log(`closed with ${close.code} (${meaning})${close.reason ? `: ${close.reason}` : ''}`)

    if (state === 'stopped') return

    switch (close.code) {
      case serverClose.maxAge:
        return retryLater(Math.random() * 1000)
      case serverClose.authExpired:
      case serverClose.authRevoked:
        return retryLater(0)
      case serverClose.unauthenticated:
        log('the server refused the credentials: no reconnect')
        return setState('signed-out')
      case serverClose.serviceRestart:
        return retryLater(Math.random() * 3000)
      default:
        return retryLater(backoff())
    }
  }

  function disconnected() {
    stopHeartbeat()
    clearTimeout(healthyTimer)
    for (const subscription of topics.values()) {
      subscription.generation++
      if (subscription.state !== 'forbidden') setTopicState(subscription, 'idle')
    }
  }

  function retryLater(delay: number) {
    setState('waiting')
    clearTimeout(retryTimer)
    retryAt = Date.now() + delay
    retryTimer = setTimeout(() => void connect(), delay)
    log(`next try in ${(delay / 1000).toFixed(1)} s`)
    emitStatus()
  }

  function reconnectNow(reason: string) {
    if (state !== 'waiting') return
    log(`${reason}: try now`)
    void connect()
  }

  function clearRetry() {
    clearTimeout(retryTimer)
    retryTimer = undefined
    retryAt = null
  }

  function backoff() {
    const ceiling = Math.min(backoffMax, backoffBase * 2 ** attempt)
    attempt += 1
    return Math.random() * ceiling
  }

  function send(message: object) {
    if (socket?.readyState !== openState) return
    socket.send(JSON.stringify(message))
  }

  function topicOf(message: ServerMessage) {
    return message.topic === undefined ? undefined : topics.get(message.topic)
  }

  function setState(next: ConnectionState) {
    state = next
    emitStatus()
  }

  function setTopicState(subscription: Subscription, next: TopicState) {
    subscription.state = next
    notifyTopic(subscription)
  }

  function notifyTopic(subscription: Subscription) {
    subscription.handlers.onState?.({
      state: subscription.state,
      cursor: subscription.cursor,
      duplicates: subscription.duplicates,
    })
  }

  function emitStatus() {
    onStatus({ state, attempt, retryAt, ...details })
  }

  return { start, stop, subscribe, unsubscribe }
}

function socketURL(url: string) {
  const result = new URL(url, typeof location === 'undefined' ? undefined : location.href)
  if (result.protocol === 'http:') result.protocol = 'ws:'
  if (result.protocol === 'https:') result.protocol = 'wss:'
  return result
}

function base64url(text: string) {
  let binary = ''
  for (const byte of new TextEncoder().encode(text)) binary += String.fromCharCode(byte)
  return btoa(binary).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '')
}

function closeMeaning(code: number) {
  return closeMeanings.get(code) ?? (code >= noPong ? 'client close' : 'unknown code')
}

function statusOf(failure: unknown) {
  return typeof failure === 'object' && failure !== null && 'status' in failure ? failure.status : undefined
}

function messageOf(failure: unknown) {
  return failure instanceof Error ? failure.message : String(failure)
}
