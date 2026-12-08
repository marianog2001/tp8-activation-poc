import ActivationForm from './components/ActivationForm'
import Timeline from './components/Timeline'
import './App.css'

/**
 * Demo UI: formulario de contratación a la izquierda, timeline de eventos
 * en vivo a la derecha (RF-08, vía WebSocket).
 */
function App() {
  return (
    <div className="app">
      <header className="app-header">
        <h1>POC · Activación de servicios con Kafka</h1>
        <p>
          Un único evento en Kafka coordina facturación, aprovisionamiento,
          notificación y CRM. Sin llamadas directas entre servicios.
        </p>
      </header>

      <main className="app-grid">
        <section className="panel">
          <ActivationForm />
        </section>

        <section className="panel panel-timeline">
          <Timeline />
        </section>
      </main>
    </div>
  )
}

export default App
