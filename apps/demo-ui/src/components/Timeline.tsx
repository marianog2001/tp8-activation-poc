import { useEffect, useMemo, useRef, useState } from 'react'
import { io, type Socket } from 'socket.io-client'

/** Evento que llega por WebSocket desde activation-api. */
interface TimelineEvent {
  correlationId: string
  eventType: string
  at: string
  step?: 'billing' | 'provisioning'
  result?: 'OK' | 'FAILED'
  status?: string
  customerId?: string
  planId?: string
  simulateFailure?: string
}

interface ActivationSummary {
  correlationId: string
  customerId: string
  planId: string
  status: string
  history: { eventType: string; at: string }[]
}

// Vacío = mismo origen (nginx proxyea /activations y /socket.io hacia
// activation-api). En dev local: VITE_API_URL=http://localhost:3000.
const API_URL = import.meta.env.VITE_API_URL ?? ''

/**
 * Timeline en vivo (RF-08): se conecta por WebSocket a activation-api y
 * muestra los eventos a medida que billing, provisioning y notification
 * los van produciendo.
 */
export default function Timeline() {
  const [events, setEvents] = useState<TimelineEvent[]>([])
  const [activations, setActivations] = useState<Record<string, ActivationSummary>>({})
  const [connected, setConnected] = useState(false)
  const socketRef = useRef<Socket | null>(null)

  useEffect(() => {
    // socket.io-client se conecta al mismo servidor (nginx proxyea
    // /socket.io hacia activation-api); con URL vacía usa window.location.
    const socket = io(API_URL || undefined, {
      path: '/socket.io',
      transports: ['websocket', 'polling'],
    })
    socketRef.current = socket

    socket.on('connect', () => setConnected(true))
    socket.on('disconnect', () => setConnected(false))

    socket.on('activation.event', (event: TimelineEvent) => {
      setEvents((prev) => [...prev, event])
    })

    socket.on('activation.changed', (summary: ActivationSummary) => {
      setActivations((prev) => ({ ...prev, [summary.correlationId]: summary }))
    })

    return () => {
      socket.disconnect()
    }
  }, [])

  const grouped = useMemo(() => {
    const map = new Map<string, TimelineEvent[]>()
    for (const event of events) {
      const list = map.get(event.correlationId) ?? []
      list.push(event)
      map.set(event.correlationId, list)
    }
    return [...map.entries()]
  }, [events])

  return (
    <div className="timeline-panel">
      <div className="timeline-header">
        <h2>Timeline de eventos</h2>
        <span className={connected ? 'badge badge-ok' : 'badge badge-off'}>
          {connected ? '● en vivo' : '○ desconectado'}
        </span>
      </div>

      {events.length === 0 && (
        <p className="timeline-empty">
          Contratá un plan para ver los eventos llegar en tiempo real.
        </p>
      )}

      {grouped.map(([correlationId, list]) => {
        const summary = activations[correlationId]
        return (
          <div key={correlationId} className="timeline-card">
            <div className="timeline-card-header">
              <code>{correlationId.slice(0, 8)}</code>
              <span className={`status status-${(summary?.status ?? 'PENDING').toLowerCase()}`}>
                {summary?.status ?? 'PENDING'}
              </span>
            </div>

            {summary && (
              <div className="timeline-meta">
                {summary.customerId} · {summary.planId}
              </div>
            )}

            <ol className="timeline-list">
              {list.map((event, index) => (
                <li
                  key={`${event.eventType}-${index}-${event.at}`}
                  className={event.result === 'FAILED' ? 'is-failed' : 'is-ok'}
                >
                  <span className="timeline-dot" />
                  <span className="timeline-type">{event.eventType}</span>
                  {event.step && (
                    <span className="timeline-step">
                      {event.step}: {event.result}
                    </span>
                  )}
                  <time>{new Date(event.at).toLocaleTimeString()}</time>
                </li>
              ))}
            </ol>
          </div>
        )
      })}
    </div>
  )
}
