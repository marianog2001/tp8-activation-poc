# ---------------------------------------------------------------------------
# Smoke test de la POC: verifica los 5 escenarios de la demo.
#
#   .\scripts\smoke-test.ps1
#
# Requiere: docker compose up -d  (todo levantado y healthy).
# ---------------------------------------------------------------------------

$ErrorActionPreference = 'Stop'

$API = 'http://localhost:3000'
$UI = 'http://localhost:5173'
$MAIL = 'http://localhost:8025'
$CRM = 'http://localhost:3010'   # no expuesto; se consulta via docker exec

function Write-Step($msg) { Write-Host "`n=== $msg ===" -ForegroundColor Cyan }
function Ok($msg)   { Write-Host "  [OK] $msg" -ForegroundColor Green }
function Fail($msg) { Write-Host "  [FAIL] $msg" -ForegroundColor Red }

# --- 0. Salud de los servicios --------------------------------------------
Write-Step '0. Salud de los contenedores'
$ps = docker compose ps --format '{{.Name}} {{.Status}}'
$ps | ForEach-Object { Write-Host "  $_" }
$unhealthy = $ps | Where-Object { $_ -match 'unhealthy|restarting|exited' }
if ($unhealthy) { Fail 'Hay contenedores unhealthy'; exit 1 } else { Ok 'Todos healthy/running' }

# --- 1. Camino feliz -------------------------------------------------------
Write-Step '1. Escenario 1: camino feliz (simulateFailure=none)'
$body = @{ customerId = 'C-1001'; planId = 'PLAN DIGITAL'; simulateFailure = 'none' } | ConvertTo-Json
$resp = Invoke-RestMethod -Method Post -Uri "$API/activations" -ContentType 'application/json' -Body $body
$actId = $resp.activationId
Ok "202 Accepted · activationId=$actId · status=$($resp.status)"

if ($resp.status -ne 'PENDING') { Fail 'El estado inicial debe ser PENDING'; exit 1 }

# Espera a que la saga termine (provisioning tarda 1-3 s).
$deadline = (Get-Date).AddSeconds(30)
$final = $null
do {
  Start-Sleep -Milliseconds 700
  $final = Invoke-RestMethod -Uri "$API/activations/$actId"
} while ($final.status -in @('PENDING', 'IN_PROGRESS') -and (Get-Date) -lt $deadline)

Ok "estado final=$($final.status)"
Ok "pasos: billing=$($final.steps.billing.status) provisioning=$($final.steps.provisioning.status)"
Ok "historial: $(($final.history | ForEach-Object { $_.eventType }) -join ' -> ')"

if ($final.status -ne 'ACTIVE') { Fail 'Se esperaba ACTIVE'; exit 1 }
$types = $final.history | ForEach-Object { $_.eventType }
foreach ($required in @('ActivationRequested', 'BillingAccountCreated', 'ProvisioningCompleted', 'ActivationCompleted')) {
  if ($types -notcontains $required) { Fail "Falta $required en el historial"; exit 1 }
}
Ok 'Todos los eventos esperados presentes'

# --- 2. Fallo en billing ---------------------------------------------------
Write-Step '2. Escenario 2: fallo en billing'
$body = @{ customerId = 'C-1002'; planId = 'PLAN DIGITAL'; simulateFailure = 'billing' } | ConvertTo-Json
$resp2 = Invoke-RestMethod -Method Post -Uri "$API/activations" -ContentType 'application/json' -Body $body
$deadline = (Get-Date).AddSeconds(30)
do {
  Start-Sleep -Milliseconds 700
  $f2 = Invoke-RestMethod -Uri "$API/activations/$($resp2.activationId)"
} while ($f2.status -in @('PENDING', 'IN_PROGRESS') -and (Get-Date) -lt $deadline)

Ok "estado final=$($f2.status) (esperado FAILED)"
if ($f2.status -ne 'FAILED') { Fail 'Se esperaba FAILED'; exit 1 }
$t2 = $f2.history | ForEach-Object { $_.eventType }
if ($t2 -notcontains 'BillingFailed') { Fail 'Falta BillingFailed'; exit 1 }
if ($t2 -notcontains 'ActivationFailed') { Fail 'Falta ActivationFailed'; exit 1 }
Ok 'BillingFailed -> ActivationFailed correctos'

# --- 3. Fallo en provisioning ---------------------------------------------
Write-Step '3. Escenario 3: fallo en provisioning'
$body = @{ customerId = 'C-1003'; planId = 'PLAN DIGITAL'; simulateFailure = 'provisioning' } | ConvertTo-Json
$resp3 = Invoke-RestMethod -Method Post -Uri "$API/activations" -ContentType 'application/json' -Body $body
$deadline = (Get-Date).AddSeconds(30)
do {
  Start-Sleep -Milliseconds 700
  $f3 = Invoke-RestMethod -Uri "$API/activations/$($resp3.activationId)"
} while ($f3.status -in @('PENDING', 'IN_PROGRESS') -and (Get-Date) -lt $deadline)

Ok "estado final=$($f3.status) (esperado FAILED)"
if ($f3.status -ne 'FAILED') { Fail 'Se esperaba FAILED'; exit 1 }
$t3 = $f3.history | ForEach-Object { $_.eventType }
if ($t3 -notcontains 'ProvisioningFailed') { Fail 'Falta ProvisioningFailed'; exit 1 }
Ok 'ProvisioningFailed correcto'

# --- 4. Emails en Mailhog --------------------------------------------------
Write-Step '4. Emails en Mailhog (RF-07)'
Start-Sleep -Seconds 3
try {
  $mails = Invoke-RestMethod -Uri "$MAIL/api/v2/messages"
  Ok "mensajes en Mailhog: $($mails.total)"
  $mails.items | Select-Object -First 5 | ForEach-Object {
    # Mailhog guarda el subject codificado en Content.Headers.Subject.
    $subject = $_.Content.Headers.Subject -join ''
    if (-not $subject) { $subject = '(sin subject)' }
    $to = ($_.To | ForEach-Object { "$($_.Mailbox)@$($_.Domain)" }) -join ','
    Write-Host "    - $subject -> $to"
  }
  if ($mails.total -lt 2) { Fail 'Se esperaban al menos 2 emails (1 OK + 1 fallo)' } else { Ok 'Emails de bienvenida y de error presentes' }
} catch { Fail "No se pudo consultar Mailhog: $_" }

# --- 5. Fan-out en crm-analytics (RF-10) -----------------------------------
Write-Step '5. crm-analytics: event_log (RF-10)'
try {
  # Se consulta vía Mongo directamente (crm no expone HTTP). El script JS va
  # en un archivo porque PowerShell interpreta los `$` de las agregaciones.
  $js = Join-Path $PSScriptRoot 'inspect-crm-count.js'
  docker cp $js tp8-mongo:/tmp/inspect-count.js 2>$null | Out-Null
  $report = docker exec tp8-mongo mongosh --quiet crm_analytics_db --file /tmp/inspect-count.js 2>$null
  if ($report) {
    $report | ForEach-Object { Write-Host "    $_" }
    if (($report -join "`n") -match 'duplicados eventId.*\r?\n\s*0') { Ok 'event_log sin eventId duplicados' }
    else { Fail 'Hay eventId duplicados en event_log' }
  }
  else { Fail 'No se pudo consultar event_log' }
} catch { Fail "No se pudo consultar event_log: $_" }

# --- 6. UI -----------------------------------------------------------------
Write-Step '6. Demo UI (RF-08)'
try {
  $html = Invoke-WebRequest -Uri $UI -UseBasicParsing
  # Es una SPA: el HTML es solo el shell con <div id="root">; el contenido
  # (Timeline) vive en el bundle JS. Con 200 + root alcanza para verificar.
  if ($html.StatusCode -eq 200 -and $html.Content -match 'id="root"') { Ok 'UI responde 200 (SPA shell con #root)' }
  else { Fail 'UI responde pero no parece la app' }
} catch { Fail "UI no responde: $_" }

Write-Host "`n=== SMOKE TEST COMPLETADO ===" -ForegroundColor Cyan
