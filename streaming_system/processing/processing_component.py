"""
Processing Component - Capa de Procesamiento del Sistema de Streaming.

Responsabilidades:
- Aplicar reglas de detección de fraude sobre cada transacción.
- Calcular un risk_score acumulado basado en las reglas activadas.
- Enriquecer la transacción con metadata del análisis.
- Publicar transacciones sospechosas (risk_score >= 50) al topic 'suspicious_transactions'.

Reglas de Negocio:
1. Monto elevado: amount > 10,000 → +40
2. Alta frecuencia: >5 transacciones del mismo user_id en 1 minuto → +30
3. Horario inusual: transacción entre 01:00 y 05:00 → +15
4. Ubicación sospechosa: cambio de país vs última transacción del usuario → +35
5. Monto redondo alto: múltiplo de 1000 y > 5000 → +10
"""

import json
import logging
from datetime import datetime, timedelta
from collections import defaultdict
from kafka import KafkaProducer

logger = logging.getLogger(__name__)

# Umbral de riesgo para considerar una transacción como sospechosa
RISK_THRESHOLD = 50


class ProcessingComponent:
    """Componente de procesamiento que aplica reglas de detección de fraude."""

    def __init__(self, bootstrap_servers='localhost:9092'):
        """
        Inicializa el componente de procesamiento.

        Args:
            bootstrap_servers: Dirección del cluster de Kafka.
        """
        self.bootstrap_servers = bootstrap_servers

        # Producer con idempotencia para evitar duplicados
        self.producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8'),
            key_serializer=lambda k: k.encode('utf-8') if k else None,
            acks='all',
            retries=3,
            enable_idempotence=True
        )

        # Estado en memoria para reglas stateful
        # Ventana temporal de transacciones por usuario (regla 2)
        self._user_transactions = defaultdict(list)

        # Última ubicación conocida por usuario (regla 4)
        self._user_last_location = {}

        logger.info("ProcessingComponent inicializado correctamente")

    def process_transaction(self, transaction: dict):
        """
        Procesa una transacción aplicando todas las reglas de fraude.

        Args:
            transaction: Transacción validada proveniente de la capa de ingestión.
        """
        try:
            risk_score = 0
            triggered_rules = []

            # Aplicar cada regla
            score, rule = self._rule_high_amount(transaction)
            if rule:
                risk_score += score
                triggered_rules.append(rule)

            score, rule = self._rule_high_frequency(transaction)
            if rule:
                risk_score += score
                triggered_rules.append(rule)

            score, rule = self._rule_unusual_hour(transaction)
            if rule:
                risk_score += score
                triggered_rules.append(rule)

            score, rule = self._rule_suspicious_location(transaction)
            if rule:
                risk_score += score
                triggered_rules.append(rule)

            score, rule = self._rule_round_amount(transaction)
            if rule:
                risk_score += score
                triggered_rules.append(rule)

            # Actualizar estado para futuras evaluaciones
            self._update_user_state(transaction)

            # Evaluar si supera el umbral
            if risk_score >= RISK_THRESHOLD:
                self._publish_suspicious(transaction, risk_score, triggered_rules)
            else:
                logger.info(
                    f"Transacción {transaction['transaction_id']} - "
                    f"risk_score={risk_score} (bajo umbral {RISK_THRESHOLD})"
                )

        except Exception as e:
            logger.error(
                f"Error procesando transacción {transaction.get('transaction_id', 'unknown')}: {e}",
                exc_info=True
            )

    # =========================================================================
    # REGLAS DE DETECCIÓN DE FRAUDE
    # =========================================================================

    def _rule_high_amount(self, transaction: dict) -> tuple:
        """
        Regla 1: Monto elevado.
        Transacciones con amount > 10,000 reciben +40 de risk_score.

        Args:
            transaction: Transacción a evaluar.

        Returns:
            Tupla (score, rule_name) o (0, None) si no aplica.
        """
        if transaction['amount'] > 10000:
            logger.debug(
                f"Regla HIGH_AMOUNT activada: amount={transaction['amount']}"
            )
            return 40, 'high_amount'
        return 0, None

    def _rule_high_frequency(self, transaction: dict) -> tuple:
        """
        Regla 2: Alta frecuencia.
        Más de 5 transacciones del mismo user_id en una ventana de 1 minuto → +30.

        Utiliza una ventana deslizante en memoria por user_id.

        Args:
            transaction: Transacción a evaluar.

        Returns:
            Tupla (score, rule_name) o (0, None) si no aplica.
        """
        user_id = transaction['user_id']
        now = self._parse_timestamp(transaction['timestamp'])

        if now is None:
            return 0, None

        # Limpiar transacciones fuera de la ventana de 1 minuto
        window_start = now - timedelta(minutes=1)
        self._user_transactions[user_id] = [
            ts for ts in self._user_transactions[user_id]
            if ts > window_start
        ]

        # Contar transacciones en la ventana actual (sin contar la actual aún)
        count_in_window = len(self._user_transactions[user_id])

        if count_in_window > 5:
            logger.debug(
                f"Regla HIGH_FREQUENCY activada: user={user_id}, "
                f"count={count_in_window} en 1 min"
            )
            return 30, 'high_frequency'
        return 0, None

    def _rule_unusual_hour(self, transaction: dict) -> tuple:
        """
        Regla 3: Horario inusual.
        Transacciones realizadas entre las 01:00 y 05:00 → +15.

        Args:
            transaction: Transacción a evaluar.

        Returns:
            Tupla (score, rule_name) o (0, None) si no aplica.
        """
        timestamp = self._parse_timestamp(transaction['timestamp'])

        if timestamp is None:
            return 0, None

        hour = timestamp.hour

        if 1 <= hour < 5:
            logger.debug(
                f"Regla UNUSUAL_HOUR activada: hour={hour}"
            )
            return 15, 'unusual_hour'
        return 0, None

    def _rule_suspicious_location(self, transaction: dict) -> tuple:
        """
        Regla 4: Ubicación sospechosa.
        Cambio de país respecto a la última transacción del usuario → +35.

        Args:
            transaction: Transacción a evaluar.

        Returns:
            Tupla (score, rule_name) o (0, None) si no aplica.
        """
        user_id = transaction['user_id']
        current_country = transaction['location'].get('country', '').upper()

        if not current_country:
            return 0, None

        # Si hay una ubicación previa registrada, comparar
        if user_id in self._user_last_location:
            last_country = self._user_last_location[user_id]
            if last_country != current_country:
                logger.debug(
                    f"Regla SUSPICIOUS_LOCATION activada: user={user_id}, "
                    f"last={last_country} → current={current_country}"
                )
                return 35, 'suspicious_location'

        return 0, None

    def _rule_round_amount(self, transaction: dict) -> tuple:
        """
        Regla 5: Monto redondo alto.
        amount es múltiplo exacto de 1,000 y mayor a 5,000 → +10.

        Args:
            transaction: Transacción a evaluar.

        Returns:
            Tupla (score, rule_name) o (0, None) si no aplica.
        """
        amount = transaction['amount']

        if amount > 5000 and amount % 1000 == 0:
            logger.debug(
                f"Regla ROUND_AMOUNT activada: amount={amount}"
            )
            return 10, 'round_amount'
        return 0, None

    # =========================================================================
    # MÉTODOS AUXILIARES
    # =========================================================================

    def _update_user_state(self, transaction: dict):
        """
        Actualiza el estado en memoria del usuario tras procesar una transacción.
        Se usa para las reglas stateful (frecuencia y ubicación).

        Args:
            transaction: Transacción procesada.
        """
        user_id = transaction['user_id']
        timestamp = self._parse_timestamp(transaction['timestamp'])

        # Actualizar ventana de frecuencia
        if timestamp:
            self._user_transactions[user_id].append(timestamp)

        # Actualizar última ubicación
        country = transaction['location'].get('country', '').upper()
        if country:
            self._user_last_location[user_id] = country

    def _parse_timestamp(self, timestamp_str: str) -> datetime:
        """
        Parsea un timestamp ISO 8601.

        Args:
            timestamp_str: String con formato ISO 8601 (ej: 2024-01-15T02:30:00Z).

        Returns:
            Objeto datetime o None si no se puede parsear.
        """
        try:
            # Soportar formato con y sin 'Z'
            ts = timestamp_str.replace('Z', '+00:00')
            return datetime.fromisoformat(ts)
        except (ValueError, AttributeError) as e:
            logger.warning(f"No se pudo parsear timestamp '{timestamp_str}': {e}")
            return None

    def _publish_suspicious(self, transaction: dict, risk_score: int, triggered_rules: list):
        """
        Publica una transacción sospechosa al topic 'suspicious_transactions'
        con metadata del análisis.

        Args:
            transaction: Transacción original.
            risk_score: Puntaje de riesgo calculado.
            triggered_rules: Lista de nombres de reglas activadas.
        """
        # Determinar prioridad de la alerta
        if risk_score >= 80:
            priority = 'CRITICAL'
        elif risk_score >= 65:
            priority = 'HIGH'
        else:
            priority = 'MEDIUM'

        # Enriquecer la transacción con metadata del análisis
        enriched_transaction = {
            **transaction,
            'risk_score': risk_score,
            'triggered_rules': triggered_rules,
            'analyzed_at': datetime.utcnow().isoformat() + 'Z',
            'alert_priority': priority
        }

        # Publicar usando user_id como key para particionamiento
        self.producer.send(
            'suspicious_transactions',
            key=transaction['user_id'],
            value=enriched_transaction
        )
        self.producer.flush()

        logger.warning(
            f"TRANSACCIÓN SOSPECHOSA DETECTADA: "
            f"id={transaction['transaction_id']}, "
            f"user={transaction['user_id']}, "
            f"amount={transaction['amount']}, "
            f"risk_score={risk_score}, "
            f"priority={priority}, "
            f"rules={triggered_rules}"
        )

    def close(self):
        """Cierra la conexión del producer de Kafka."""
        self.producer.close()
        logger.info("ProcessingComponent cerrado correctamente")
