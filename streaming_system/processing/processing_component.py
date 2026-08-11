from kafka import KafkaProducer
import json

class ProcessingComponent:
    def __init__(self):
        self.producer = KafkaProducer(bootstrap_servers='localhost:9092')

    def apply_rules(self, transaction):
        # Placeholder for business rules
        if transaction['amount'] > 10000:
            return True
        return False

    def process_transactions(self, transaction):
        if self.apply_rules(transaction):
            self.producer.send('suspicious_transactions', json.dumps(transaction).encode('utf-8'))