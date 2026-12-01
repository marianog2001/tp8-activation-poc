import { useState } from 'react'


function ActivationForm() {

    const [customerId, setCustomerId] = useState<string>('')
    const [planId, setPlanId] = useState<string>('')
    const [failMode, setFailMode] = useState<string>('none')

    async function handleSubmit(event: React.FormEvent<HTMLFormElement>): Promise<void> {
        event?.preventDefault()

        // declarar la variable de entorno para la URL del backend 

        try {
            const response = await fetch('http://localhost:3000/activations', {
                method: 'POST',
                headers: {
                    'Content-Type': 'application/json',
                },
                body: JSON.stringify({
                    customerId: customerId,
                    planId: planId,
                    failMode: failMode,
                }),
            })

            if (!response.ok) {
                throw new Error(`HTTP error! status: ${response.status}`)
            }   

            const result = await response.json()

            console.log('Activation successful:', result)

        } catch (error) {
            console.error('Error during activation:', error)
        }

        console.log('Customer ID:', customerId)
        console.log('Plan ID:', planId)
        console.log('Fail Mode:', failMode)

    }



  return (
    <form onSubmit={handleSubmit} className="activation-form">
        <h2>Formulario de activación</h2>
      <label htmlFor="customerId">Customer ID</label>
      <input type="text" id="customerId" name="customerId" onChange={(e) => setCustomerId(e.target.value)} />
      <label htmlFor="planId">Plan ID</label>
        <input type="text" id="planId" name="planId" value={planId} onChange={(e) => setPlanId(e.target.value)} />
        <label htmlFor="failMode">Fail Mode</label>
        <select id="failMode" name="failMode" onChange={(e) => setFailMode(e.target.value)}>
            <option value="none">None</option>
            <option value="billing">Billing</option>
            <option value="provisioning">Provisioning</option>

        </select>
      <button type="submit">Enviar</button>
    </form>
  )
}

export default ActivationForm