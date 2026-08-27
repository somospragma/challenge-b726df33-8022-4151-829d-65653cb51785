"""
Main - Orquestador End-to-End del Sistema de Streaming.

Este módulo coordina los 3 componentes del pipeline:
1. IngestionComponent → Consume y valida transacciones.
2. ProcessingComponent → Aplica reglas de detección de fraude.
3. AlertingComponent → Genera alertas para transacciones sospechosas.

Modos de ejecución:
- Kafka mode (default): Conecta con un broker Kafka real.
- Demo mode (--demo): Simula el pipeline completo sin necesidad de Kafka.

Uso:
    python -m streaming_system.main              # Kafka mode
    python -m streaming_system.main --demo       # Demo mode (sin Kafka)
"""

import sys
import json
import logging
import argparse
import threading
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def run_kafka_mode(bootstrap_servers='localhost:9092'):
    """
    Ejecuta el pipeline completo conectado a un broker Kafka.

    Levanta cada componente en un thread separado:
    - Ingestion: consume del topic 'transactions' y pasa al processing.
    - Alerting: consume del topic 'suspicious_transactions'.

    El ProcessingComponent es invocado internamente por Ingestion.

    Args:
        bootstrap_servers: Dirección del cluster Kafka.
    """
    from streaming_system.ingestion.ingestion_component import IngestionComponent
    from streaming_system.alerting.alerting_component import AlertingComponent

    logger.info("=" * 70)
    logger.info("SISTEMA DE STREAMING - DETECCIÓN DE FRAUDE EN TIEMPO REAL")
    logger.info("=" * 70)
    logger.info(f"Modo: KAFKA | Broker: {bootstrap_servers}")
    logger.info("=" * 70)

    # Inicializar componentes
    ingestion = IngestionComponent(bootstrap_servers=bootstrap_servers)
    alerting = AlertingComponent(bootstrap_servers=bootstrap_servers)

    # Ejecutar en threads separados
    ingestion_thread = threading.Thread(
        target=ingestion.process_transactions,
        name='IngestionThread',
        daemon=True
    )
    alerting_thread = threading.Thread(
        target=alerting.generate_alerts,
        name='AlertingThread',
        daemon=True
    )

    logger.info("Iniciando componentes...")
    ingestion_thread.start()
    alerting_thread.start()

    logger.info("Pipeline activo. Presiona Ctrl+C para detener.")

    try:
        ingestion_thread.join()
        alerting_thread.join()
    except KeyboardInterrupt:
        logger.info("\nDeteniendo sistema...")
        ingestion.close()
        alerting.close()
        logger.info("Sistema detenido correctamente.")


def run_demo_mode():
    """
    Ejecuta una simulación completa del pipeline sin necesidad de Kafka.

    Genera transacciones de prueba con diferentes escenarios y las pasa
    directamente por el pipeline: Ingestion → Processing → Alerting.

    Ideal para demostración y verificación del flujo end-to-end.
    """
    from unittest.mock import patch, MagicMock
    from streaming_system.processing.processing_component import ProcessingComponent
    from streaming_system.alerting.alerting_component import AlertingComponent

    logger.info("=" * 70)
    logger.info("SISTEMA DE STREAMING - MODO DEMO (SIN KAFKA)")
    logger.info("=" * 70)
    logger.info("Simulando pipeline completo: Ingestión → Procesamiento → Alertas")
    logger.info("=" * 70)

    # Transacciones de prueba con diferentes escenarios
    test_transactions = [
        {
            'transaction_id': 'txn_001',
            'user_id': 'usr_100',
            'amount': 250.00,
            'currency': 'COP',
            'timestamp': '2024-01-15T10:30:00Z',
            'merchant_id': 'merch_supermarket',
            'location': {'country': 'CO', 'city': 'Bogotá'},
            'type': 'pos',
            '_scenario': 'Normal - compra en supermercado'
        },
        {
            'transaction_id': 'txn_002',
            'user_id': 'usr_200',
            'amount': 25000.00,
            'currency': 'USD',
            'timestamp': '2024-01-15T03:15:00Z',
            'merchant_id': 'merch_crypto_exchange',
            'location': {'country': 'US', 'city': 'Miami'},
            'type': 'online',
            '_scenario': 'SOSPECHOSA - Monto alto + horario inusual + monto redondo'
        },
        {
            'transaction_id': 'txn_003',
            'user_id': 'usr_300',
            'amount': 8000.00,
            'currency': 'USD',
            'timestamp': '2024-01-15T14:00:00Z',
            'merchant_id': 'merch_electronics',
            'location': {'country': 'CO', 'city': 'Medellín'},
            'type': 'pos',
            '_scenario': 'Normal - monto redondo pero en horario normal'
        },
        {
            'transaction_id': 'txn_004',
            'user_id': 'usr_200',
            'amount': 15000.00,
            'currency': 'USD',
            'timestamp': '2024-01-15T03:20:00Z',
            'merchant_id': 'merch_wire_transfer',
            'location': {'country': 'RU', 'city': 'Moscú'},
            'type': 'transfer',
            '_scenario': 'SOSPECHOSA - Monto alto + horario inusual + cambio de país (US→RU)'
        },
        {
            'transaction_id': 'txn_005',
            'user_id': 'usr_400',
            'amount': 500.00,
            'currency': 'COP',
            'timestamp': '2024-01-15T02:00:00Z',
            'merchant_id': 'merch_atm',
            'location': {'country': 'CO', 'city': 'Cali'},
            'type': 'atm',
            '_scenario': 'Normal - monto bajo aunque en horario inusual'
        },
        {
            'transaction_id': 'txn_006',
            'user_id': 'usr_500',
            'amount': 12000.00,
            'currency': 'USD',
            'timestamp': '2024-01-15T16:45:00Z',
            'merchant_id': 'merch_jewelry',
            'location': {'country': 'CO', 'city': 'Cartagena'},
            'type': 'pos',
            '_scenario': 'SOSPECHOSA - Monto elevado + monto redondo'
        },
        {
            # Transacción duplicada para probar deduplicación
            'transaction_id': 'txn_006',
            'user_id': 'usr_500',
            'amount': 12000.00,
            'currency': 'USD',
            'timestamp': '2024-01-15T16:45:00Z',
            'merchant_id': 'merch_jewelry',
            'location': {'country': 'CO', 'city': 'Cartagena'},
            'type': 'pos',
            '_scenario': 'DUPLICADA - Misma transacción (debe ser filtrada)'
        },
        {
            'transaction_id': 'txn_invalid_001',
            'user_id': 'usr_600',
            'amount': -100.00,
            'currency': 'USD',
            'timestamp': '2024-01-15T10:00:00Z',
            'merchant_id': 'merch_test',
            'location': {'country': 'CO', 'city': 'Bogotá'},
            'type': 'online',
            '_scenario': 'INVÁLIDA - Monto negativo (debe ir al DLQ)'
        }
    ]

    # Inicializar componentes con Kafka mockeado
    with patch('streaming_system.processing.processing_component.KafkaProducer') as mock_producer:
        mock_producer_instance = MagicMock()
        mock_producer.return_value = mock_producer_instance

        processing = ProcessingComponent()

    with patch('streaming_system.alerting.alerting_component.KafkaConsumer'):
        alerting = AlertingComponent()

    # Esquema de validación (simplificado del ingestion component)
    required_fields = ['transaction_id', 'user_id', 'amount', 'currency',
                       'timestamp', 'merchant_id', 'location']

    logger.info(f"\nProcesando {len(test_transactions)} transacciones de prueba...\n")

    transactions_processed = 0
    transactions_rejected = 0
    alerts_generated = 0

    for i, txn in enumerate(test_transactions, 1):
        scenario = txn.pop('_scenario', 'Sin descripción')

        logger.info(f"\n{'─' * 70}")
        logger.info(f"TRANSACCIÓN {i}/{len(test_transactions)}: {scenario}")
        logger.info(f"  ID: {txn['transaction_id']} | User: {txn['user_id']} | "
                    f"Amount: ${txn['amount']:,.2f} {txn['currency']}")
        logger.info(f"{'─' * 70}")

        # Paso 1: Validación (simula ingestion)
        missing = [f for f in required_fields if f not in txn]
        if missing:
            logger.error(f"  → RECHAZADA: Campos faltantes {missing} → DLQ")
            transactions_rejected += 1
            continue

        if not isinstance(txn['amount'], (int, float)) or txn['amount'] <= 0:
            logger.error(f"  → RECHAZADA: Monto inválido ({txn['amount']}) → DLQ")
            transactions_rejected += 1
            continue

        # Paso 2: Procesamiento (reglas de fraude)
        processing.process_transaction(txn)
        transactions_processed += 1

        # Paso 3: Verificar si se generó alerta
        # Recalculamos para pasar al alerting directamente
        risk_score = 0
        triggered_rules = []

        score, rule = processing._rule_high_amount(txn)
        if rule:
            risk_score += score
            triggered_rules.append(rule)

        score, rule = processing._rule_high_frequency(txn)
        if rule:
            risk_score += score
            triggered_rules.append(rule)

        score, rule = processing._rule_unusual_hour(txn)
        if rule:
            risk_score += score
            triggered_rules.append(rule)

        score, rule = processing._rule_suspicious_location(txn)
        if rule:
            risk_score += score
            triggered_rules.append(rule)

        score, rule = processing._rule_round_amount(txn)
        if rule:
            risk_score += score
            triggered_rules.append(rule)

        if risk_score >= 50:
            # Enriquecer y pasar al alerting
            enriched = {
                **txn,
                'risk_score': risk_score,
                'triggered_rules': triggered_rules,
                'analyzed_at': datetime.utcnow().isoformat() + 'Z',
                'alert_priority': 'CRITICAL' if risk_score >= 80 else 'HIGH' if risk_score >= 65 else 'MEDIUM'
            }
            alert = alerting.process_alert(enriched)
            if alert:
                alerts_generated += 1

    # Resumen final
    metrics = alerting.get_metrics()

    logger.info(f"\n\n{'=' * 70}")
    logger.info("RESUMEN DE LA SIMULACIÓN")
    logger.info(f"{'=' * 70}")
    logger.info(f"  Total transacciones recibidas:    {len(test_transactions)}")
    logger.info(f"  Transacciones procesadas:         {transactions_processed}")
    logger.info(f"  Transacciones rechazadas (DLQ):   {transactions_rejected}")
    logger.info(f"  Alertas generadas:                {alerts_generated}")
    logger.info(f"  Duplicados filtrados:             {metrics['duplicates_filtered']}")
    logger.info(f"  Alertas CRITICAL:                 {metrics['by_priority']['CRITICAL']}")
    logger.info(f"  Alertas HIGH:                     {metrics['by_priority']['HIGH']}")
    logger.info(f"  Alertas MEDIUM:                   {metrics['by_priority']['MEDIUM']}")
    logger.info(f"{'=' * 70}")
    logger.info("Demo completada exitosamente.")


def main():
    """Punto de entrada principal del sistema."""
    parser = argparse.ArgumentParser(
        description='Sistema de Streaming - Detección de Fraude en Tiempo Real'
    )
    parser.add_argument(
        '--demo',
        action='store_true',
        help='Ejecutar en modo demo (sin Kafka)'
    )
    parser.add_argument(
        '--bootstrap-servers',
        default='localhost:9092',
        help='Dirección del broker Kafka (default: localhost:9092)'
    )

    args = parser.parse_args()

    if args.demo:
        run_demo_mode()
    else:
        run_kafka_mode(bootstrap_servers=args.bootstrap_servers)


if __name__ == '__main__':
    main()
