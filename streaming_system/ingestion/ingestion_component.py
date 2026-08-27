"""
Ingestion Component - Capa de Ingestión del Sistema de Streaming.

Responsabilidades:
- Consumir transacciones del topic 'transactions' de Kafka.
- Validar el esquema JSON de cada mensaje.
- Enviar mensajes inválidos al Dead Letter Queue (dlq_transactions).
- Pasar transacciones válidas al ProcessingComponent.
"""

import json
import logging
from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer

from streaming_system.processing.processing_component import ProcessingComponent

# Configuración de logging estructurado
logger = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

# Campos obligatorios que toda transacción debe tener
REQUIRED_FIELDS = [
    'transaction_id',
    'user_id',
    'amount',
    'currency',
    'timestamp',
    'merchant_id',
    'location'
]


class IngestionComponent:
    """Componente de ingestión que consume, valida y enruta transacciones."""

    def __init__(self, bootstrap_servers='localhost:9092'):
        """
        Inicializa el componente de ingestión.

        Args:
            bootstrap_servers: Dirección del cluster de Kafka.
        """
        self.bootstrap_servers = bootstrap_servers

        # Consumer del topic principal de transacciones
        self.consumer = KafkaConsumer(
            'transactions',
            bootstrap_servers=self.bootstrap_servers,
            auto_offset_reset='earliest',
            enable_auto_commit=False,  # Commit manual para at-least-once
            group_id='transaction-group',
            max_poll_records=100  # Control de backpressure
        )

        # Producer para enviar mensajes inválidos al DLQ
        self.dlq_producer = KafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode('utf-8')
        )

        # Instancia del componente de procesamiento
        self.processing = ProcessingComponent(bootstrap_servers=self.bootstrap_servers)

        logger.info("IngestionComponent inicializado correctamente")

    def validate_schema(self, transaction: dict) -> tuple:
        """
        Valida que la transacción tenga todos los campos obligatorios
        y tipos de dato correctos.

        Args:
            transaction: Diccionario con los datos de la transacción.

        Returns:
            Tupla (is_valid: bool, error_message: str | None)
        """
        # Verificar campos obligatorios
        missing_fields = [f for f in REQUIRED_FIELDS if f not in transaction]
        if missing_fields:
            return False, f"Campos faltantes: {missing_fields}"

        # Verificar que amount sea numérico y positivo
        if not isinstance(transaction['amount'], (int, float)):
            return False, f"'amount' debe ser numérico, recibido: {type(transaction['amount']).__name__}"

        if transaction['amount'] <= 0:
            return False, f"'amount' debe ser positivo, recibido: {transaction['amount']}"

        # Verificar que location tenga country
        if not isinstance(transaction['location'], dict):
            return False, "'location' debe ser un objeto con 'country'"

        if 'country' not in transaction['location']:
            return False, "'location' debe contener el campo 'country'"

        return True, None

    def send_to_dlq(self, raw_message: bytes, error_reason: str):
        """
        Envía un mensaje inválido al Dead Letter Queue para análisis posterior.

        Args:
            raw_message: Mensaje original en bytes.
            error_reason: Razón por la cual el mensaje fue rechazado.
        """
        dlq_record = {
            'original_message': raw_message.decode('utf-8', errors='replace'),
            'error_reason': error_reason,
            'rejected_at': datetime.utcnow().isoformat() + 'Z',
            'source_topic': 'transactions'
        }

        try:
            self.dlq_producer.send('dlq_transactions', value=dlq_record)
            self.dlq_producer.flush()
            logger.warning(f"Mensaje enviado al DLQ: {error_reason}")
        except Exception as e:
            logger.error(f"Error enviando al DLQ: {e}")

    def process_transactions(self):
        """
        Loop principal de consumo de transacciones.
        Consume mensajes, valida y enruta al procesamiento o al DLQ.
        """
        logger.info("Iniciando consumo de transacciones del topic 'transactions'...")

        for message in self.consumer:
            try:
                # Paso 1: Deserializar JSON
                try:
                    transaction = json.loads(message.value.decode('utf-8'))
                except (json.JSONDecodeError, UnicodeDecodeError) as e:
                    self.send_to_dlq(message.value, f"JSON inválido: {str(e)}")
                    self._commit_offset()
                    continue

                # Paso 2: Validar esquema
                is_valid, error = self.validate_schema(transaction)
                if not is_valid:
                    self.send_to_dlq(message.value, error)
                    self._commit_offset()
                    continue

                # Paso 3: Pasar al componente de procesamiento
                logger.info(
                    f"Transacción válida recibida: "
                    f"id={transaction['transaction_id']}, "
                    f"user={transaction['user_id']}, "
                    f"amount={transaction['amount']} {transaction['currency']}"
                )

                self.processing.process_transaction(transaction)

                # Paso 4: Commit manual del offset tras procesamiento exitoso
                self._commit_offset()

            except Exception as e:
                logger.error(f"Error inesperado procesando mensaje: {e}", exc_info=True)
                self.send_to_dlq(message.value, f"Error inesperado: {str(e)}")
                self._commit_offset()

    def _commit_offset(self):
        """Commit manual del offset del consumer."""
        try:
            self.consumer.commit()
        except Exception as e:
            logger.error(f"Error en commit de offset: {e}")

    def close(self):
        """Cierra las conexiones de Kafka."""
        self.consumer.close()
        self.dlq_producer.close()
        self.processing.close()
        logger.info("IngestionComponent cerrado correctamente")
