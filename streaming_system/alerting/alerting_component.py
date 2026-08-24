from kafka import KafkaConsumer
import json

class AlertingComponent:
    def __init__(self):
        self.consumer = KafkaConsumer(
            'suspicious_transactions',
            bootstrap_servers='localhost:9092',
            auto_offset_reset='earliest',
            enable_auto_commit=True,
            group_id='alert-group'
        )

    def generate_alerts(self):
        for message in self.consumer:
            transaction = json.loads(message.value.decode('utf-8'))
            print(f"Alert generated for transaction: {transaction}")