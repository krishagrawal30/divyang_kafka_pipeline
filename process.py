import json
import time
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import KafkaError
from config import *

def create_consumer():
    """Create Kafka consumer with retry logic"""
    for attempt in range(MAX_RETRIES):
        try:
            consumer = KafkaConsumer(
                RAW_DATA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                consumer_timeout_ms=PROCESSOR_TIMEOUT_MS
            )
            print("[Processor] Consumer connected to Kafka successfully")
            return consumer
        except Exception as e:
            print(f"[Processor] Consumer connection attempt {attempt + 1}/{MAX_RETRIES} failed: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY_SECONDS)
            else:
                raise

def create_producer():
    """Create Kafka producer with retry logic"""
    for attempt in range(MAX_RETRIES):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3
            )
            print("[Processor] Producer connected to Kafka successfully")
            return producer
        except Exception as e:
            print(f"[Processor] Producer connection attempt {attempt + 1}/{MAX_RETRIES} failed: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY_SECONDS)
            else:
                raise

consumer = create_consumer()
producer = create_producer()

def transform(record):
    """Extract only relevant fields and rename for clarity"""
    return {
        "table_name": record.get("table_name__1_"),
        "state_code": record.get("state_code__2_"),
        "age_group": record.get("age_group__6_"),
        "total_disabled_persons": record.get("total_number_of_disabled_persons_persons__7_")
    }

def process_messages():
    print("[Processor] Listening for messages...")
    try:
        for message in consumer:
            try:
                record = message.value
                processed = transform(record)
                
                # Send with callback to handle success/failure
                future = producer.send(PROCESSED_DATA_TOPIC, processed)
                future.get(timeout=KAFKA_SEND_TIMEOUT_SECONDS)  # Wait for send to complete
                
                print(f"[Processor] Processed: {processed.get('age_group', 'Unknown')} -> {processed.get('total_disabled_persons', 'Unknown')}")
                # Removed sleep for faster processing
            except Exception as e:
                print(f"[Processor] Error processing message: {e}")
                continue
    except KeyboardInterrupt:
        print("\n[Processor] Shutting down gracefully...")
    except Exception as e:
        print(f"[Processor] Error: {e}")
    finally:
        producer.close()
        consumer.close()

if __name__ == '__main__':
    process_messages()
