"""
Alerting Component - Capa de Alertas del Sistema de Streaming.

Responsabilidades:
- Consumir transacciones sospechosas del topic 'suspicious_transactions'.
- Deduplicar alertas por transaction_id (evita alertas repetidas).
- Priorizar alertas según risk_score (CRITICAL, HIGH, MEDIUM).
- Generar alertas estructuradas con toda la información relevante.
- Extensible a canales de notificación (email, webhook, SMS).
"""

import json
import logging
from datetime import datetime, timedelta
from collections import OrderedDict
from kafka import KafkaConsumer

logger = logging.getLogger(__name__)


class AlertCache:
    """
    Cache de deduplicación con TTL para evitar alertas repetidas.

    Usa un OrderedDict para mantener orden de inserción y facilitar
    la expiración de entradas antiguas.
    """

    def __init__(self, ttl_seconds=300):
        """
        Args:
            ttl_seconds: Tiempo de vida de cada entrada en el cache (default: 5 min).
        """
        self._cache = OrderedDict()
        self._ttl = timedelta(seconds=ttl_seconds)

    def is_duplicate(self, transaction_id: str) -> bool:
        """
        Verifica si una transacción ya fue alertada recientemente.

        Args:
            transaction_id: ID de la transacción a verificar.

        Returns:
            True si ya existe en el cache (duplicada), False si es nueva.
        """
        self._cleanup_expired()

        if transaction_id in self._cache:
            return True

        # Registrar nueva entrada
        self._cache[transaction_id] = datetime.utcnow()
        return False

    def _cleanup_expired(self):
        """Elimina entradas expiradas del cache."""
        now = datetime.utcnow()
        expired_keys = []

        for key, timestamp in self._cache.items():
            if now - timestamp > self._ttl:
                expired_keys.append(key)
            else:
                # Como está ordenado, si este no expiró, los siguientes tampoco
                break

        for key in expired_keys:
            del self._cache[key]

    @property
    def size(self) -> int:
        """Retorna el número de entradas activas en el cache."""
        return len(self._cache)


class AlertingComponent:
    """Componente de alertas que consume transacciones sospechosas y genera notificaciones."""

    def __init__(self, bootstrap_servers='localhost:9092'):
        """
        Inicializa el componente de alertas.

        Args:
            bootstrap_servers: Dirección del cluster de Kafka.
        """
        self.bootstrap_servers = bootstrap_servers

        # Consumer del topic de transacciones sospechosas
        self.consumer = KafkaConsumer(
            'suspicious_transactions',
            bootstrap_servers=self.bootstrap_servers,
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='alert-group',
            value_deserializer=lambda m: json.loads(m.decode('utf-8'))
        )

        # Cache de deduplicación con TTL de 5 minutos
        self._alert_cache = AlertCache(ttl_seconds=300)

        # Contadores de métricas
        self._metrics = {
            'total_received': 0,
            'total_alerts_generated': 0,
            'duplicates_filtered': 0,
            'by_priority': {'CRITICAL': 0, 'HIGH': 0, 'MEDIUM': 0}
        }

        logger.info("AlertingComponent inicializado correctamente")

    def generate_alerts(self):
        """
        Loop principal de consumo y generación de alertas.
        Consume del topic 'suspicious_transactions', deduplica y genera alertas.
        """
        logger.info("Iniciando consumo de transacciones sospechosas...")

        for message in self.consumer:
            try:
                transaction = message.value
                self._metrics['total_received'] += 1

                transaction_id = transaction.get('transaction_id', 'unknown')

                # Paso 1: Deduplicación
                if self._alert_cache.is_duplicate(transaction_id):
                    self._metrics['duplicates_filtered'] += 1
                    logger.debug(
                        f"Alerta duplicada filtrada: {transaction_id}"
                    )
                    continue

                # Paso 2: Generar alerta estructurada
                alert = self._build_alert(transaction)

                # Paso 3: Despachar según prioridad
                self._dispatch_alert(alert)

                self._metrics['total_alerts_generated'] += 1
                self._metrics['by_priority'][alert['priority']] += 1

            except Exception as e:
                logger.error(f"Error procesando alerta: {e}", exc_info=True)

    def process_alert(self, transaction: dict):
        """
        Procesa una transacción sospechosa de forma directa (sin Kafka consumer).
        Útil para integración directa en modo demo/simulación.

        Args:
            transaction: Transacción sospechosa con metadata de análisis.
        """
        self._metrics['total_received'] += 1
        transaction_id = transaction.get('transaction_id', 'unknown')

        # Deduplicación
        if self._alert_cache.is_duplicate(transaction_id):
            self._metrics['duplicates_filtered'] += 1
            logger.debug(f"Alerta duplicada filtrada: {transaction_id}")
            return None

        # Generar y despachar
        alert = self._build_alert(transaction)
        self._dispatch_alert(alert)

        self._metrics['total_alerts_generated'] += 1
        self._metrics['by_priority'][alert['priority']] += 1

        return alert

    def _build_alert(self, transaction: dict) -> dict:
        """
        Construye una alerta estructurada con toda la información relevante.

        Args:
            transaction: Transacción sospechosa con metadata del análisis.

        Returns:
            Diccionario con la alerta estructurada.
        """
        priority = transaction.get('alert_priority', 'MEDIUM')
        risk_score = transaction.get('risk_score', 0)
        triggered_rules = transaction.get('triggered_rules', [])

        alert = {
            'alert_id': f"ALERT-{transaction.get('transaction_id', 'unknown')}",
            'priority': priority,
            'timestamp': datetime.utcnow().isoformat() + 'Z',
            'transaction': {
                'id': transaction.get('transaction_id'),
                'user_id': transaction.get('user_id'),
                'amount': transaction.get('amount'),
                'currency': transaction.get('currency'),
                'merchant_id': transaction.get('merchant_id'),
                'location': transaction.get('location'),
                'original_timestamp': transaction.get('timestamp')
            },
            'analysis': {
                'risk_score': risk_score,
                'triggered_rules': triggered_rules,
                'analyzed_at': transaction.get('analyzed_at'),
                'rules_description': self._describe_rules(triggered_rules)
            },
            'recommended_action': self._get_recommended_action(priority, risk_score)
        }

        return alert

    def _describe_rules(self, triggered_rules: list) -> list:
        """
        Genera descripciones legibles de las reglas activadas.

        Args:
            triggered_rules: Lista de nombres de reglas.

        Returns:
            Lista de descripciones legibles.
        """
        descriptions = {
            'high_amount': 'Monto de transacción superior a $10,000',
            'high_frequency': 'Más de 5 transacciones en ventana de 1 minuto',
            'unusual_hour': 'Transacción en horario inusual (01:00-05:00)',
            'suspicious_location': 'Cambio de país respecto a última ubicación conocida',
            'round_amount': 'Monto redondo sospechoso (múltiplo de $1,000 y > $5,000)'
        }
        return [descriptions.get(rule, rule) for rule in triggered_rules]

    def _get_recommended_action(self, priority: str, risk_score: int) -> str:
        """
        Determina la acción recomendada según la prioridad.

        Args:
            priority: Nivel de prioridad de la alerta.
            risk_score: Puntaje de riesgo.

        Returns:
            String con la acción recomendada.
        """
        if priority == 'CRITICAL':
            return 'BLOQUEAR transacción inmediatamente y contactar al usuario'
        elif priority == 'HIGH':
            return 'Retener transacción para revisión manual del equipo antifraude'
        else:
            return 'Monitorear actividad del usuario en las próximas 24 horas'

    def _dispatch_alert(self, alert: dict):
        """
        Despacha la alerta a los canales correspondientes según prioridad.

        Actualmente implementa logging estructurado. Extensible a:
        - Email (para CRITICAL)
        - Webhook (para HIGH y CRITICAL)
        - Dashboard (para todas)

        Args:
            alert: Alerta estructurada.
        """
        priority = alert['priority']
        transaction = alert['transaction']
        analysis = alert['analysis']

        separator = "=" * 70

        if priority == 'CRITICAL':
            logger.critical(
                f"\n{separator}\n"
                f"🚨 ALERTA CRÍTICA DE FRAUDE\n"
                f"{separator}\n"
                f"  Alert ID:     {alert['alert_id']}\n"
                f"  Prioridad:    {priority}\n"
                f"  Usuario:      {transaction['user_id']}\n"
                f"  Monto:        ${transaction['amount']:,.2f} {transaction['currency']}\n"
                f"  Comercio:     {transaction['merchant_id']}\n"
                f"  Ubicación:    {transaction['location']}\n"
                f"  Risk Score:   {analysis['risk_score']}/100\n"
                f"  Reglas:       {', '.join(analysis['triggered_rules'])}\n"
                f"  Acción:       {alert['recommended_action']}\n"
                f"{separator}"
            )
        elif priority == 'HIGH':
            logger.warning(
                f"\n{separator}\n"
                f"⚠️  ALERTA HIGH DE FRAUDE\n"
                f"{separator}\n"
                f"  Alert ID:     {alert['alert_id']}\n"
                f"  Prioridad:    {priority}\n"
                f"  Usuario:      {transaction['user_id']}\n"
                f"  Monto:        ${transaction['amount']:,.2f} {transaction['currency']}\n"
                f"  Ubicación:    {transaction['location']}\n"
                f"  Risk Score:   {analysis['risk_score']}/100\n"
                f"  Reglas:       {', '.join(analysis['triggered_rules'])}\n"
                f"  Acción:       {alert['recommended_action']}\n"
                f"{separator}"
            )
        else:
            logger.info(
                f"\n{separator}\n"
                f"ℹ️  ALERTA MEDIUM DE FRAUDE\n"
                f"{separator}\n"
                f"  Alert ID:     {alert['alert_id']}\n"
                f"  Prioridad:    {priority}\n"
                f"  Usuario:      {transaction['user_id']}\n"
                f"  Monto:        ${transaction['amount']:,.2f} {transaction['currency']}\n"
                f"  Risk Score:   {analysis['risk_score']}/100\n"
                f"  Reglas:       {', '.join(analysis['triggered_rules'])}\n"
                f"  Acción:       {alert['recommended_action']}\n"
                f"{separator}"
            )

    def get_metrics(self) -> dict:
        """Retorna las métricas acumuladas del componente de alertas."""
        return {
            **self._metrics,
            'cache_size': self._alert_cache.size
        }

    def close(self):
        """Cierra la conexión del consumer de Kafka."""
        self.consumer.close()
        logger.info(
            f"AlertingComponent cerrado. "
            f"Métricas finales: {json.dumps(self._metrics)}"
        )
