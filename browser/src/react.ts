import { useEffect, useRef, useState } from 'react'
import type { Connection, Snapshot, TopicState } from './connection.js'

export interface TopicOptions<S extends Snapshot, U> {
  load: () => Promise<S>
  /** Returns the next value. Do not change the value that apply gets. */
  apply: (value: S, update: U) => S
}

export interface TopicValue<S> {
  /** The snapshot with every update after it, or null before the first snapshot. */
  value: S | null
  state: TopicState
}

/**
 * Subscribes to the topic while the component is mounted. A connection holds one subscription for each topic,
 * so use one useTopic for each topic.
 */
export function useTopic<S extends Snapshot, U = unknown>(
  connection: Connection,
  topic: string,
  options: TopicOptions<S, U>,
): TopicValue<S> {
  const [value, setValue] = useState<S | null>(null)
  const [state, setState] = useState<TopicState>('idle')
  const latest = useRef(options)

  useEffect(() => {
    latest.current = options
  })

  useEffect(() => {
    setValue(null)
    setState('idle')
    connection.subscribe<S, U>(topic, {
      load: () => latest.current.load(),
      reset: (snapshot) => setValue(() => snapshot),
      apply: (update) => setValue((current) => (current === null ? current : latest.current.apply(current, update))),
      onState: (view) => setState(view.state),
    })

    return () => connection.unsubscribe(topic)
  }, [connection, topic])

  return { value, state }
}
