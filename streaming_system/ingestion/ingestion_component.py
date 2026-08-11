from kafka import KafkaConsumer
import json

class IngestionComponent:
    def __init__(self):
        self.consumer = KafkaConsumer(
            'transactions',
            bootstrap_servers='localhost:9092',
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='transaction-group'
        )

    def process_transactions(self):
        for message in self.consumer:
            transaction = json.loads(message.value.decode('utf-8'))
            print(f"Ingested transaction: {transaction}")