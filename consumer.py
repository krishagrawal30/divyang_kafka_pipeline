import json
import time
from kafka import KafkaConsumer
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure
from config import *

def create_consumer():
    """Create Kafka consumer with retry logic"""
    for attempt in range(MAX_RETRIES):
        try:
            consumer = KafkaConsumer(
                PROCESSED_DATA_TOPIC,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                auto_offset_reset='earliest',
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                consumer_timeout_ms=CONSUMER_TIMEOUT_MS
            )
            print("[Consumer] Connected to Kafka successfully")
            return consumer
        except Exception as e:
            print(f"[Consumer] Attempt {attempt + 1}/{MAX_RETRIES} failed: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY_SECONDS)
            else:
                raise

def create_mongo_client():
    """Create MongoDB client with retry logic"""
    for attempt in range(MAX_RETRIES):
        try:
            client = MongoClient(MONGODB_URL, serverSelectionTimeoutMS=5000)
            # Test the connection
            client.admin.command('ismaster')
            print("[Consumer] Connected to MongoDB successfully")
            return client
        except ConnectionFailure as e:
            print(f"[Consumer] MongoDB connection attempt {attempt + 1}/{MAX_RETRIES} failed: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY_SECONDS)
            else:
                raise

consumer = create_consumer()
client = create_mongo_client()
db = client[MONGODB_DATABASE]
collection = db[MONGODB_COLLECTION]

print("[Consumer] Waiting for messages...")

try:
    for message in consumer:
        try:
            record = message.value
            if record and 'age_group' in record:
                # Add timestamp to avoid exact duplicates
                record['timestamp'] = time.time()
                result = collection.insert_one(record)
                print(f"Stored: {record.get('age_group', 'Unknown')} -> {record.get('total_disabled_persons', 'Unknown')} (ID: {result.inserted_id})")
            else:
                print(f"[Consumer] Received invalid record: {record}")
        except Exception as e:
            print(f"[Consumer] Error processing message: {e}")
            continue
except KeyboardInterrupt:
    print("\n[Consumer] Shutting down gracefully...")
except Exception as e:
    print(f"[Consumer] Error: {e}")
finally:
    consumer.close()
    client.close()
