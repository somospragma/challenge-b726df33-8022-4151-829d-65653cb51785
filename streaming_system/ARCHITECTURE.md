# Arquitectura del Sistema de Streaming - Detección de Fraude en Tiempo Real

## Diagrama de Arquitectura (Mermaid)

```mermaid
flowchart LR
    %% Fuentes de datos
    subgraph Sources["Data Sources"]
        POS["POS Terminal"]
        WEB["Plataforma Online"]
        TRF["Transferencias"]
    end

    %% Kafka Topics
    subgraph Kafka["Apache Kafka"]
        T1[("Topic: transactions")]
        T2[("Topic: suspicious_transactions")]
        DLQ[("Topic: dlq_transactions")]
    end

    %% Componentes del pipeline
    subgraph Pipeline["Stream Processing Pipeline"]
        ING["Ingestion Component\n─────────────────\n• Validación de esquema\n• Deserialización JSON\n• Commit manual offsets"]
        PROC["Processing Component\n─────────────────\n• 5 Reglas de fraude\n• Risk Score (0-100)\n• Enriquecimiento"]
        ALERT["Alerting Component\n─────────────────\n• Deduplicación (TTL 5min)\n• Priorización\n• Notificaciones"]
    end

    %% Salidas
    subgraph Actions["Acciones"]
        BLOCK["CRITICAL\nBloquear transacción"]
        REVIEW["HIGH\nRevisión manual"]
        MONITOR["MEDIUM\nMonitorear 24h"]
    end

    %% Flujo principal
    POS --> T1
    WEB --> T1
    TRF --> T1
    T1 --> ING
    ING -->|"válida"| PROC
    ING -->|"inválida"| DLQ
    PROC -->|"risk >= 50"| T2
    T2 --> ALERT
    ALERT --> BLOCK
    ALERT --> REVIEW
    ALERT --> MONITOR

    %% Estilos
    style Sources fill:#e1f5fe,stroke:#0288d1
    style Kafka fill:#fff3e0,stroke:#f57c00
    style Pipeline fill:#e8f5e9,stroke:#388e3c
    style Actions fill:#fce4ec,stroke:#c62828
    style DLQ fill:#ffebee,stroke:#d32f2f
```

## Diagrama de Flujo de Detección de Fraude

```mermaid
flowchart TD
    START["Transacción recibida"] --> VALID{"¿JSON válido?\n¿Campos completos?"}
    VALID -->|"No"| DLQ["Dead Letter Queue\n(dlq_transactions)"]
    VALID -->|"Sí"| R1

    subgraph Rules["Evaluación de Reglas de Fraude"]
        R1{"Regla 1\namount > $10,000?"} -->|"+40"| SCORE
        R1 -->|"No"| R2
        R2{"Regla 2\n>5 txn/min\nmismo usuario?"} -->|"+30"| SCORE
        R2 -->|"No"| R3
        R3{"Regla 3\nHora entre\n01:00-05:00?"} -->|"+15"| SCORE
        R3 -->|"No"| R4
        R4{"Regla 4\nCambio de\npaís?"} -->|"+35"| SCORE
        R4 -->|"No"| R5
        R5{"Regla 5\nMúltiplo $1000\ny > $5000?"} -->|"+10"| SCORE
        R5 -->|"No"| SCORE
    end

    SCORE["Calcular\nrisk_score total"] --> THRESHOLD{"risk_score >= 50?"}
    THRESHOLD -->|"No"| OK["Transacción OK\n(log y descarta)"]
    THRESHOLD -->|"Sí"| PRIORITY

    subgraph Alert["Clasificación de Alerta"]
        PRIORITY{"Prioridad"} -->|">= 80"| CRIT["CRITICAL\nBloquear inmediatamente"]
        PRIORITY -->|">= 65"| HIGH["HIGH\nRetener para revisión"]
        PRIORITY -->|">= 50"| MED["MEDIUM\nMonitorear usuario"]
    end

    style Rules fill:#fff8e1,stroke:#f9a825
    style Alert fill:#fce4ec,stroke:#c62828
    style DLQ fill:#ffebee,stroke:#d32f2f
    style OK fill:#e8f5e9,stroke:#388e3c
```

## Diagrama de Arquitectura (ASCII)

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
