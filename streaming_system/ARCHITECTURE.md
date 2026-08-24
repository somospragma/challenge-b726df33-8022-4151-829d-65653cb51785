# Arquitectura del Sistema de Streaming - Detección de Fraude en Tiempo Real

## Diagrama de Arquitectura

```
┌─────────────────┐     ┌─────────────────────┐     ┌─────────────────────┐     ┌──────────────────┐
│   Data Source   │     │   Ingestion Layer   │     │  Processing Layer   │     │  Alerting Layer  │
│  (Transacciones)│────▶│                     │────▶│                     │────▶│                  │
│                 │     │  KafkaConsumer       │     │  Reglas de negocio  │     │  KafkaConsumer   │
│  - POS          │     │  Topic: transactions │     │  Fraud Detection    │     │  Notificaciones  │
│  - Online       │     │  Deserialización    │     │  KafkaProducer       │     │  Priorización    │
│  - Transferencia│     │  Validación esquema  │     │  Topic: suspicious  │     │  Deduplicación   │
└─────────────────┘     └─────────────────────┘     └─────────────────────┘     └──────────────────┘
                                │                            │                           │
                                ▼                            ▼                           ▼
                        ┌──────────────┐            ┌──────────────┐           ┌──────────────┐
                        │  Dead Letter │            │   Metrics    │           │  Alert Store │
                        │    Queue     │            │   & Logging  │           │  (Histórico) │
                        └──────────────┘            └──────────────┘           └──────────────┘
```

## Componentes del Sistema

### 1. Ingestion Layer (Capa de Ingestión)

- **Responsabilidad:** Consumir transacciones del topic `transactions`, validar el esquema del mensaje y pasarlo a la capa de procesamiento.
- **Tecnología:** KafkaConsumer con consumer group `transaction-group`.
- **Validación:** Verifica que el mensaje sea JSON válido y contenga los campos obligatorios: `transaction_id`, `amount`, `currency`, `timestamp`, `user_id`, `merchant_id`, `location`.
- **Manejo de errores:** Mensajes inválidos (JSON malformado o campos faltantes) se envían a un Dead Letter Queue en el topic `dlq_transactions` para análisis posterior.
- **Configuración clave:**
  - `auto_offset_reset='earliest'` para no perder mensajes al iniciar.
  - Commit manual tras procesamiento exitoso para garantizar at-least-once delivery.

### 2. Processing Layer (Capa de Procesamiento)

- **Responsabilidad:** Aplicar reglas de detección de fraude sobre cada transacción y calcular un puntaje de riesgo (`risk_score`).
- **Tecnología:** KafkaProducer con `enable_idempotence=True` que envía transacciones sospechosas al topic `suspicious_transactions`.
- **Entrada:** Transacción validada proveniente de la capa de ingestión.
- **Salida:** Transacción enriquecida con `risk_score` (0-100), lista de reglas activadas y timestamp del análisis.
- **Umbral:** Si `risk_score >= 50`, la transacción se publica en el topic de sospechosas.

### 3. Alerting Layer (Capa de Alertas)

- **Responsabilidad:** Consumir transacciones sospechosas del topic `suspicious_transactions`, deduplicar, priorizar y generar notificaciones.
- **Tecnología:** KafkaConsumer con consumer group `alert-group`.
- **Priorización:**
  - CRITICAL: risk_score >= 80
  - HIGH: risk_score >= 65
  - MEDIUM: risk_score >= 50
- **Deduplicación:** Cache en memoria con TTL de 5 minutos por `transaction_id` para evitar alertas duplicadas.
- **Canales de notificación:** Logging estructurado (extensible a email, SMS, webhook).

### 4. Dead Letter Queue (DLQ)

- **Responsabilidad:** Almacenar mensajes que no pudieron ser procesados correctamente.
- **Topic:** `dlq_transactions`
- **Uso:** Permite reprocessing manual o automatizado sin bloquear el pipeline principal.

---

## Reglas de Negocio para Detección de Fraude

| # | Regla | Condición | Risk Score |
|---|-------|-----------|------------|
| 1 | Monto elevado | `amount > 10,000` | +40 |
| 2 | Alta frecuencia | Más de 5 transacciones del mismo `user_id` en ventana de 1 minuto | +30 |
| 3 | Horario inusual | Transacción realizada entre las 01:00 y 05:00 hora local | +15 |
| 4 | Ubicación sospechosa | Cambio de país respecto a la última transacción conocida del usuario | +35 |
| 5 | Monto redondo alto | `amount` es múltiplo exacto de 1,000 y mayor a 5,000 | +10 |

**Umbral de alerta:** Una transacción se considera sospechosa cuando la suma de los risk_score de las reglas activadas es **>= 50**.

**Ejemplos de activación:**
- Transacción de $15,000 (regla 1: +40) a las 02:00 AM (regla 3: +15) → risk_score = 55 → ALERTA
- Transacción de $500 a las 10:00 AM → risk_score = 0 → OK
- 6 transacciones en 1 minuto (regla 2: +30) desde otro país (regla 4: +35) → risk_score = 65 → ALERTA

---

## Decisiones de Escalabilidad

| Decisión | Justificación |
|----------|---------------|
| Particiones por `user_id` | Garantiza orden de transacciones por usuario y permite paralelismo horizontal |
| Consumer Groups independientes | Cada capa (ingestion, alerting) tiene su propio consumer group, permitiendo escalar consumidores de forma independiente |
| Serialización JSON con validación de esquema | Validación temprana en la capa de ingestión evita propagar errores a capas downstream |
| Procesamiento stateless (reglas 1, 3, 5) | No requieren estado compartido entre instancias, escalan horizontalmente sin límite |
| Procesamiento stateful con ventana temporal (regla 2) | Ventana deslizante en memoria por `user_id`, aprovechando la partición por key para data locality |
| Idempotencia del productor | `enable_idempotence=True` evita mensajes duplicados ante reintentos de red |
| Commit manual de offsets | Commit tras procesamiento exitoso evita pérdida de mensajes (at-least-once) |
| Dead Letter Queue | Mensajes inválidos no bloquean el pipeline, permite reprocessing posterior |
| Backpressure handling | Control de tasa de consumo mediante `max_poll_records` para evitar saturación |

---

## Flujo de Datos End-to-End

1. Una transacción llega al topic `transactions` (producida por los sistemas upstream: POS, plataforma online, transferencias).
2. **IngestionComponent** consume el mensaje, valida el esquema JSON.
   - Si es inválido → envía al DLQ (`dlq_transactions`).
   - Si es válido → pasa al ProcessingComponent.
3. **ProcessingComponent** recibe la transacción validada, aplica las 5 reglas de detección de fraude y calcula el `risk_score` acumulado.
4. Si `risk_score >= 50` → produce al topic `suspicious_transactions` con la transacción enriquecida (score, reglas activadas, timestamp de análisis).
5. **AlertingComponent** consume del topic de sospechosas, verifica deduplicación, asigna prioridad (CRITICAL/HIGH/MEDIUM) y genera la alerta correspondiente.

---

## Estructura de Mensajes

### Transacción de entrada (topic: transactions)
```json
{
  "transaction_id": "txn_abc123",
  "user_id": "usr_456",
  "amount": 15000.00,
  "currency": "USD",
  "timestamp": "2024-01-15T02:30:00Z",
  "merchant_id": "merch_789",
  "location": {
    "country": "CO",
    "city": "Bogotá"
  },
  "type": "online"
}
```

### Transacción sospechosa (topic: suspicious_transactions)
```json
{
  "transaction_id": "txn_abc123",
  "user_id": "usr_456",
  "amount": 15000.00,
  "currency": "USD",
  "timestamp": "2024-01-15T02:30:00Z",
  "merchant_id": "merch_789",
  "location": {
    "country": "CO",
    "city": "Bogotá"
  },
  "type": "online",
  "risk_score": 55,
  "triggered_rules": ["high_amount", "unusual_hour"],
  "analyzed_at": "2024-01-15T02:30:01Z",
  "alert_priority": "MEDIUM"
}
```
