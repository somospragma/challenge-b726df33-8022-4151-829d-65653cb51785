# Sistema de Streaming - Detección de Fraude en Tiempo Real

Sistema de procesamiento de datos en streaming para una compañía fintech que detecta transacciones fraudulentas en tiempo real usando Apache Kafka.

## Arquitectura

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│   Sources   │────▶│  Ingestion  │────▶│ Processing  │────▶│  Alerting   │
│  (POS/Web)  │     │ (Validación)│     │(5 Reglas)   │     │(Priorización│
└─────────────┘     └──────┬──────┘     └─────────────┘     └─────────────┘
                           │
                           ▼
                    ┌─────────────┐
                    │     DLQ     │
                    │(Msg inválidos)│
                    └─────────────┘
```

## Requisitos

- Python 3.10+
- pip
- Apache Kafka (solo para modo producción; la demo funciona sin Kafka)

## Instalación

```bash
# Clonar el repositorio
git clone <repo-url>
cd challenge-b726df33-8022-4151-829d-65653cb51785

# Instalar dependencias
pip install -r requirements.txt
```

## Ejecución

### Modo Demo (sin Kafka)

Simula el pipeline completo con transacciones de prueba. No requiere infraestructura externa.

```bash
python -m streaming_system.main --demo
```

Salida esperada:
- Procesamiento de 8 transacciones con diferentes perfiles de riesgo.
- Alertas generadas para transacciones sospechosas.
- Deduplicación de transacciones repetidas.
- Rechazo de transacciones inválidas al DLQ.
- Resumen final con métricas.

### Modo Kafka (producción)

Requiere un broker Kafka corriendo en `localhost:9092`.

```bash
# Terminal 1: Iniciar el pipeline (ingestion + alerting)
python -m streaming_system.main

# Terminal 2: Generar transacciones de prueba
python -m streaming_system.demo_producer --count 20 --rate 1

# Generar ráfaga para activar regla de frecuencia
python -m streaming_system.demo_producer --burst usr_200
```

### Opciones de línea de comandos

**main.py:**
| Argumento | Descripción | Default |
|-----------|-------------|---------|
| `--demo` | Ejecutar en modo demo (sin Kafka) | False |
| `--bootstrap-servers` | Dirección del broker Kafka | localhost:9092 |

**demo_producer.py:**
| Argumento | Descripción | Default |
|-----------|-------------|---------|
| `--count` | Número de transacciones a generar | 20 |
| `--rate` | Intervalo en segundos entre transacciones | 1.0 |
| `--burst` | Enviar ráfaga para un user_id (activa regla de frecuencia) | None |
| `--bootstrap-servers` | Dirección del broker Kafka | localhost:9092 |

## Estructura del Proyecto

```
streaming_system/
├── ARCHITECTURE.md              # Documentación de arquitectura y decisiones
├── RESPUESTAS_EVALUACION.md     # Respuestas para dimensiones evaluadas
├── main.py                      # Orquestador del pipeline (entry point)
├── demo_producer.py             # Generador de transacciones de prueba
├── ingestion/
│   └── ingestion_component.py   # Consumo, validación y DLQ
├── processing/
│   └── processing_component.py  # Reglas de fraude y risk_score
└── alerting/
    └── alerting_component.py    # Priorización, deduplicación y alertas
```

## Componentes

### 1. Ingestion Component
- Consume transacciones del topic `transactions`.
- Valida esquema JSON (campos obligatorios, tipos de dato).
- Envía mensajes inválidos al Dead Letter Queue (`dlq_transactions`).
- Commit manual de offsets para garantizar at-least-once delivery.

### 2. Processing Component
- Aplica 5 reglas de detección de fraude:

| Regla | Condición | Risk Score |
|-------|-----------|------------|
| Monto elevado | amount > $10,000 | +40 |
| Alta frecuencia | >5 transacciones/minuto del mismo usuario | +30 |
| Horario inusual | Entre 01:00 y 05:00 | +15 |
| Ubicación sospechosa | Cambio de país vs última transacción | +35 |
| Monto redondo alto | Múltiplo de $1,000 y > $5,000 | +10 |

- Umbral de alerta: risk_score >= 50.
- Enriquece la transacción con metadata del análisis.

### 3. Alerting Component
- Consume del topic `suspicious_transactions`.
- Deduplicación por `transaction_id` (cache con TTL de 5 minutos).
- Priorización:
  - CRITICAL (risk >= 80): Bloquear transacción inmediatamente.
  - HIGH (risk >= 65): Retener para revisión manual.
  - MEDIUM (risk >= 50): Monitorear al usuario 24 horas.

## Topics de Kafka

| Topic | Descripción | Key |
|-------|-------------|-----|
| `transactions` | Transacciones de entrada (datos crudos) | user_id |
| `suspicious_transactions` | Transacciones sospechosas enriquecidas | user_id |
| `dlq_transactions` | Mensajes inválidos para análisis posterior | — |

## Formato de Mensajes

### Transacción de entrada
```json
{
  "transaction_id": "txn_abc123",
  "user_id": "usr_456",
  "amount": 15000.00,
  "currency": "USD",
  "timestamp": "2024-01-15T02:30:00Z",
  "merchant_id": "merch_789",
  "location": {"country": "CO", "city": "Bogotá"},
  "type": "online"
}
```

### Transacción sospechosa (enriquecida)
```json
{
  "transaction_id": "txn_abc123",
  "user_id": "usr_456",
  "amount": 15000.00,
  "currency": "USD",
  "timestamp": "2024-01-15T02:30:00Z",
  "merchant_id": "merch_789",
  "location": {"country": "CO", "city": "Bogotá"},
  "type": "online",
  "risk_score": 55,
  "triggered_rules": ["high_amount", "unusual_hour"],
  "analyzed_at": "2024-01-15T02:30:01Z",
  "alert_priority": "MEDIUM"
}
```

## Decisiones Técnicas Clave

- **Particionamiento por user_id:** Garantiza orden y locality de estado por usuario.
- **Commit manual de offsets:** At-least-once delivery, no se pierden transacciones.
- **Producer idempotente:** Evita duplicados ante reintentos de red.
- **Dead Letter Queue:** Mensajes inválidos no bloquean el pipeline.
- **Estado en memoria:** Aprovecha particionamiento para evitar coordinación distribuida.
- **Backpressure control:** `max_poll_records=100` evita saturación del consumidor.
