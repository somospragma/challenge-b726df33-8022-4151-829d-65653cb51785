"""
Demo Producer - Generador de Transacciones de Prueba.

Genera transacciones sintéticas con diferentes perfiles de riesgo
y las envía al topic 'transactions' de Kafka.

Útil para:
- Probar el sistema end-to-end con un broker Kafka real.
- Generar carga para pruebas de estrés.
- Demostrar escenarios de detección de fraude.

Uso:
    python -m streaming_system.demo_producer                    # 20 transacciones, 1/seg
    python -m streaming_system.demo_producer --count 100       # 100 transacciones
    python -m streaming_system.demo_producer --rate 0.5        # Una cada 0.5 seg
    python -m streaming_system.demo_producer --burst usr_999   # Ráfaga de 8 txn (alta frecuencia)
"""

import json
import random
import time
import logging
import argparse
from datetime import datetime, timedelta
from kafka import KafkaProducer

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Datos para generación aleatoria
USERS = ['usr_100', 'usr_200', 'usr_300', 'usr_400', 'usr_500']
MERCHANTS = [
    'merch_supermarket', 'merch_restaurant', 'merch_electronics',
    'merch_crypto_exchange', 'merch_jewelry', 'merch_atm',
    'merch_wire_transfer', 'merch_online_store'
]
LOCATIONS = [
    {'country': 'CO', 'city': 'Bogotá'},
    {'country': 'CO', 'city': 'Medellín'},
    {'country': 'CO', 'city': 'Cali'},
    {'country': 'CO', 'city': 'Cartagena'},
    {'country': 'US', 'city': 'Miami'},
    {'country': 'US', 'city': 'New York'},
    {'country': 'MX', 'city': 'Ciudad de México'},
    {'country': 'RU', 'city': 'Moscú'},
    {'country': 'CN', 'city': 'Shanghai'},
]
CURRENCIES = ['USD', 'COP', 'EUR']
TYPES = ['pos', 'online', 'transfer', 'atm']


def generate_normal_transaction(txn_id: int) -> dict:
    """
    Genera una transacción normal (bajo riesgo).

    Args:
        txn_id: Número secuencial para el ID de transacción.

    Returns:
        Diccionario con la transacción generada.
    """
    return {
        'transaction_id': f'txn_{txn_id:06d}',
        'user_id': random.choice(USERS),
        'amount': round(random.uniform(10, 5000), 2),
        'currency': random.choice(CURRENCIES),
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'merchant_id': random.choice(MERCHANTS),
        'location': random.choice(LOCATIONS[:4]),  # Solo Colombia
        'type': random.choice(TYPES)
    }


def generate_suspicious_high_amount(txn_id: int) -> dict:
    """
    Genera una transacción con monto elevado (risk: high_amount +40).

    Args:
        txn_id: Número secuencial para el ID de transacción.
    """
    return {
        'transaction_id': f'txn_{txn_id:06d}',
        'user_id': random.choice(USERS),
        'amount': round(random.uniform(15000, 50000), 2),
        'currency': 'USD',
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'merchant_id': random.choice(['merch_crypto_exchange', 'merch_wire_transfer']),
        'location': random.choice(LOCATIONS),
        'type': random.choice(['online', 'transfer'])
    }


def generate_suspicious_night(txn_id: int) -> dict:
    """
    Genera una transacción en horario inusual + monto alto (risk: high_amount + unusual_hour).

    Args:
        txn_id: Número secuencial para el ID de transacción.
    """
    # Hora entre 01:00 y 04:59
    night_hour = random.randint(1, 4)
    night_minute = random.randint(0, 59)
    night_time = datetime.utcnow().replace(hour=night_hour, minute=night_minute)

    return {
        'transaction_id': f'txn_{txn_id:06d}',
        'user_id': random.choice(USERS),
        'amount': round(random.uniform(11000, 30000), 2),
        'currency': 'USD',
        'timestamp': night_time.isoformat() + 'Z',
        'merchant_id': random.choice(MERCHANTS),
        'location': random.choice(LOCATIONS),
        'type': random.choice(TYPES)
    }


def generate_suspicious_location_change(txn_id: int, user_id: str) -> dict:
    """
    Genera una transacción con cambio de ubicación sospechoso (risk: suspicious_location +35).

    Args:
        txn_id: Número secuencial.
        user_id: ID del usuario para forzar cambio de país.
    """
    # Forzar ubicación en país diferente a Colombia
    foreign_locations = [loc for loc in LOCATIONS if loc['country'] != 'CO']

    return {
        'transaction_id': f'txn_{txn_id:06d}',
        'user_id': user_id,
        'amount': round(random.uniform(5000, 20000), 2),
        'currency': 'USD',
        'timestamp': datetime.utcnow().isoformat() + 'Z',
        'merchant_id': random.choice(MERCHANTS),
        'location': random.choice(foreign_locations),
        'type': 'online'
    }


def generate_burst_transactions(start_id: int, user_id: str, count: int = 8) -> list:
    """
    Genera una ráfaga de transacciones del mismo usuario para activar regla de frecuencia.

    Args:
        start_id: ID inicial de las transacciones.
        user_id: ID del usuario.
        count: Número de transacciones en la ráfaga (default: 8).

    Returns:
        Lista de transacciones.
    """
    transactions = []
    base_time = datetime.utcnow()

    for i in range(count):
        txn = {
            'transaction_id': f'txn_{start_id + i:06d}',
            'user_id': user_id,
            'amount': round(random.uniform(100, 3000), 2),
            'currency': 'COP',
            'timestamp': (base_time + timedelta(seconds=i * 5)).isoformat() + 'Z',
            'merchant_id': random.choice(MERCHANTS),
            'location': random.choice(LOCATIONS[:4]),
            'type': random.choice(TYPES)
        }
        transactions.append(txn)

    return transactions


def generate_mixed_transactions(count: int) -> list:
    """
    Genera una mezcla realista de transacciones con diferentes perfiles de riesgo.

    Distribución aproximada:
    - 60% normales
    - 15% monto alto
    - 10% horario inusual + monto alto
    - 10% cambio de ubicación
    - 5% monto redondo alto

    Args:
        count: Número total de transacciones a generar.

    Returns:
        Lista de transacciones.
    """
    transactions = []

    for i in range(1, count + 1):
        roll = random.random()

        if roll < 0.60:
            txn = generate_normal_transaction(i)
        elif roll < 0.75:
            txn = generate_suspicious_high_amount(i)
        elif roll < 0.85:
            txn = generate_suspicious_night(i)
        elif roll < 0.95:
            txn = generate_suspicious_location_change(i, random.choice(USERS))
        else:
            # Monto redondo alto
            txn = generate_normal_transaction(i)
            txn['amount'] = random.choice([6000, 7000, 8000, 9000, 10000, 15000, 20000])

        transactions.append(txn)

    return transactions


def run_producer(bootstrap_servers: str, count: int, rate: float):
    """
    Envía transacciones al topic 'transactions' de Kafka.

    Args:
        bootstrap_servers: Dirección del broker.
        count: Número de transacciones a generar.
        rate: Intervalo en segundos entre transacciones.
    """
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None
    )

    logger.info(f"Generando {count} transacciones (intervalo: {rate}s)...")

    transactions = generate_mixed_transactions(count)

    for i, txn in enumerate(transactions, 1):
        producer.send(
            'transactions',
            key=txn['user_id'],
            value=txn
        )
        logger.info(
            f"[{i}/{count}] Enviada: {txn['transaction_id']} | "
            f"user={txn['user_id']} | amount=${txn['amount']:,.2f} | "
            f"location={txn['location']['country']}"
        )
        time.sleep(rate)

    producer.flush()
    producer.close()
    logger.info(f"Completado: {count} transacciones enviadas al topic 'transactions'")


def run_burst(bootstrap_servers: str, user_id: str):
    """
    Envía una ráfaga de transacciones para activar regla de alta frecuencia.

    Args:
        bootstrap_servers: Dirección del broker.
        user_id: ID del usuario para la ráfaga.
    """
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        key_serializer=lambda k: k.encode('utf-8') if k else None
    )

    transactions = generate_burst_transactions(9000, user_id, count=8)

    logger.info(f"Enviando ráfaga de {len(transactions)} transacciones para user={user_id}...")

    for txn in transactions:
        producer.send('transactions', key=txn['user_id'], value=txn)
        logger.info(f"  Enviada: {txn['transaction_id']} | amount=${txn['amount']:,.2f}")
        time.sleep(0.1)  # Ráfaga rápida

    producer.flush()
    producer.close()
    logger.info(f"Ráfaga completada: {len(transactions)} transacciones en < 1 segundo")


def main():
    """Punto de entrada del demo producer."""
    parser = argparse.ArgumentParser(
        description='Demo Producer - Generador de transacciones de prueba'
    )
    parser.add_argument(
        '--count', type=int, default=20,
        help='Número de transacciones a generar (default: 20)'
    )
    parser.add_argument(
        '--rate', type=float, default=1.0,
        help='Intervalo en segundos entre transacciones (default: 1.0)'
    )
    parser.add_argument(
        '--burst', type=str, default=None,
        help='Enviar ráfaga para un user_id específico (activa regla de frecuencia)'
    )
    parser.add_argument(
        '--bootstrap-servers', default='localhost:9092',
        help='Dirección del broker Kafka (default: localhost:9092)'
    )

    args = parser.parse_args()

    if args.burst:
        run_burst(args.bootstrap_servers, args.burst)
    else:
        run_producer(args.bootstrap_servers, args.count, args.rate)


if __name__ == '__main__':
    main()
