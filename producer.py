import requests
import json
import time
from kafka import KafkaProducer
from kafka.errors import KafkaError
from config import *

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
            print("[Producer] Connected to Kafka successfully")
            return producer
        except Exception as e:
            print(f"[Producer] Connection attempt {attempt + 1}/{MAX_RETRIES} failed: {e}")
            if attempt < MAX_RETRIES - 1:
                time.sleep(RETRY_DELAY_SECONDS)
            else:
                raise

producer = create_producer()

def fetch_disabled_data():
    """Fetch data from API without limit - gets all available data"""
    try:
        params = {
            "api-key": API_KEY,
            "format": "json"
            # No limit parameter - fetch all available data
        }
        response = requests.get(API_URL, params=params, timeout=API_TIMEOUT_SECONDS)
        if response.status_code == 200:
            data = response.json()
            records = data.get("records", [])
            print(f"[Producer] Fetched {len(records)} records from API")
            return records
        else:
            print(f"[Producer] API request failed with status code: {response.status_code}")
            return []
    except requests.exceptions.RequestException as e:
        print(f"[Producer] API request error: {e}")
        return []
    except json.JSONDecodeError as e:
        print(f"[Producer] JSON decode error: {e}")
        return []

def produce_data():
    print("[Producer] Starting data production...")
    record_index = 0
    cached_records = []
    
    try:
        while True:
            # Fetch new records if cache is empty
            if not cached_records:
                cached_records = fetch_disabled_data()
                record_index = 0
                
            if cached_records and record_index < len(cached_records):
                try:
                    record = cached_records[record_index]
                    age_group = record.get('age_group__6_', 'Unknown')
                    print(f"[Producer] Producing record #{record_index + 1} for age group: {age_group}")
                    
                    # Send with callback to handle success/failure
                    future = producer.send(RAW_DATA_TOPIC, record)
                    future.get(timeout=KAFKA_SEND_TIMEOUT_SECONDS)  # Wait for send to complete
                    
                    record_index += 1
                    
                    # If we've sent all records, clear cache to fetch new ones
                    if record_index >= len(cached_records):
                        cached_records = []
                        print("[Producer] All records from current batch sent, will fetch new batch next")
                    
                except Exception as e:
                    print(f"[Producer] Error sending record: {e}")
                    record_index += 1  # Skip this record and continue
            else:
                print("[Producer] No records available, retrying...")
            
            print(f"[Producer] Waiting {PRODUCER_INTERVAL_SECONDS} seconds before next record...")
            time.sleep(PRODUCER_INTERVAL_SECONDS)
            
    except KeyboardInterrupt:
        print("\n[Producer] Shutting down gracefully...")
    except Exception as e:
        print(f"[Producer] Error: {e}")
    finally:
        producer.close()

if __name__ == '__main__':
    produce_data()
