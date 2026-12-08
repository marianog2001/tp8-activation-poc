import { useState } from 'react'

interface Props {
  /** Se invoca con el activationId apenas el servidor responde 202. */
  onCreated?: (activationId: string) => void
}

/**
 * RF-01: formulario de contratación con customerId, planId y un modo de
 * fallo opcional (ninguno, billing, provisioning).
 *
 * RF-02: el POST responde 202 Accepted con el activationId y el estado
 * PENDING; no espera a los demás servicios.
 */
function ActivationForm({ onCreated }: Props) {
  const [customerId, setCustomerId] = useState('C-1234')
  const [planId, setPlanId] = useState('PLAN DIGITAL')
  const [simulateFailure, setSimulateFailure] = useState('none')
  const [lastActivationId, setLastActivationId] = useState<string | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [submitting, setSubmitting] = useState(false)

  async function handleSubmit(
    event: React.FormEvent<HTMLFormElement>,
  ): Promise<void> {
    event.preventDefault()
    setError(null)
    setSubmitting(true)

    try {
      const response = await fetch(`${API_URL}/activations`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ customerId, planId, simulateFailure }),
      })

      if (!response.ok) {
        throw new Error(`HTTP error! status: ${response.status}`)
      }

      const result = (await response.json()) as {
        activationId: string
        status: string
      }

      setLastActivationId(result.activationId)
      onCreated?.(result.activationId)
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err))
    } finally {
      setSubmitting(false)
    }
  }

  return (
    <form onSubmit={handleSubmit} className="activation-form">
      <h2>Contratar plan</h2>

      <label htmlFor="customerId">Customer ID</label>
      <input
        type="text"
        id="customerId"
        name="customerId"
        value={customerId}
        onChange={(e) => setCustomerId(e.target.value)}
        required
      />

      <label htmlFor="planId">Plan</label>
      <input
        type="text"
        id="planId"
        name="planId"
        value={planId}
        onChange={(e) => setPlanId(e.target.value)}
        required
      />

      <label htmlFor="simulateFailure">Forzar fallo</label>
      <select
        id="simulateFailure"
        name="simulateFailure"
        value={simulateFailure}
        onChange={(e) => setSimulateFailure(e.target.value)}
      >
        <option value="none">Ninguno (camino feliz)</option>
        <option value="billing">Billing</option>
        <option value="provisioning">Provisioning</option>
      </select>

      <button type="submit" disabled={submitting}>
        {submitting ? 'Enviando…' : 'Contratar plan'}
      </button>

      {lastActivationId && (
        <p className="form-result">
          202 Accepted · activación <code>{lastActivationId.slice(0, 8)}</code> en
          PENDING
        </p>
      )}

      {error && <p className="form-error">Error: {error}</p>}
    </form>
  )
}

// Vacío = mismo origen (nginx proxyea /activations hacia activation-api).
// En dev local: VITE_API_URL=http://localhost:3000.
const API_URL = import.meta.env.VITE_API_URL ?? ''

export default ActivationForm
