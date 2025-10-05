# Configuration file for the data pipeline

# API Configuration
API_URL = "https://api.data.gov.in/resource/50b42aac-2ad2-4d58-9ddd-9931c64244eb"
API_KEY = "579b464db66ec23bdd000001c74352e6795f4fc4408cba87177e11fe"

# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS = 'localhost:9092'
RAW_DATA_TOPIC = 'api-raw-data'
PROCESSED_DATA_TOPIC = 'api-processed-data'

# MongoDB Configuration
MONGODB_URL = "mongodb://localhost:27017/"
MONGODB_DATABASE = "disabled_population"
MONGODB_COLLECTION = "maharashtra"

# Timing Configuration
PRODUCER_INTERVAL_SECONDS = 2
PROCESSOR_TIMEOUT_MS = 1000
CONSUMER_TIMEOUT_MS = 1000

# Retry Configuration
MAX_RETRIES = 5
RETRY_DELAY_SECONDS = 2

# Request Configuration
API_TIMEOUT_SECONDS = 30
KAFKA_SEND_TIMEOUT_SECONDS = 10