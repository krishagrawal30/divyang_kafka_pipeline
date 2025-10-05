# Real-Time Data Pipeline with Kafka, Zookeeper, and MongoDB

A comprehensive real-time data pipeline that demonstrates the integration of Apache Kafka for stream processing, with data ingestion from a public API and storage in MongoDB.

## Project Requirements Implementation

✅ **Docker Containers**: Kafka, Zookeeper, and MongoDB using docker-compose.yml  
✅ **Kafka Producer**: Periodically pulls data from Government of India API → `api-raw-data` topic  
✅ **Kafka Streams/Processor**: Filters, transforms, and enriches data → `api-processed-data` topic  
✅ **Kafka Consumer**: Reads processed data and inserts into MongoDB  
✅ **Data Verification**: MongoDB integration with CLI verification commands  

## Architecture

```
Public API → Producer → api-raw-data → Processor → api-processed-data → Consumer → MongoDB
            (Kafka)     (Topic)       (Streams)     (Topic)           (Storage)
```

## Components

- **Producer** (`producer.py`): Fetches data from Government API and publishes to Kafka
- **Processor** (`process.py`): Consumes raw data, transforms it, and publishes processed data
- **Consumer** (`consumer.py`): Consumes processed data and stores in MongoDB
- **Docker Compose**: Sets up Kafka, Zookeeper, and MongoDB services

## Prerequisites

- Docker Desktop
- Python 3.8+
- Git (optional)

## Setup Instructions

### 1. Install Dependencies

```bash
# Create and activate virtual environment (optional but recommended)
python -m venv venv
venv\Scripts\activate  # On Windows
# source venv/bin/activate  # On Linux/Mac

# Install Python packages
pip install -r requirements.txt
```

### 2. Start Infrastructure Services

```bash
# Start Kafka, Zookeeper, and MongoDB
docker-compose up -d

# Wait 30-60 seconds for services to initialize
docker-compose ps  # Check if all services are running
```

### 3. Create Kafka Topics (if needed)

```bash
# Create raw data topic
docker exec pipeline_project-kafka-1 kafka-topics --create --topic api-raw-data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Create processed data topic
docker exec pipeline_project-kafka-1 kafka-topics --create --topic api-processed-data --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

## Running the Pipeline

Open **3 separate terminals** and run each component:

### Terminal 1: Producer
```bash
python producer.py
```

### Terminal 2: Processor
```bash
python process.py
```

### Terminal 3: Consumer
```bash
python consumer.py
```

## Expected Output

### Producer
```
[Producer] Connected to Kafka successfully
[Producer] Starting data production...
[Producer] Fetched 10 records from API
[Producer] Producing record #1 for age group: Total
[Producer] Waiting 2 seconds before next record...
```

### Processor
```
[Processor] Consumer connected to Kafka successfully
[Processor] Producer connected to Kafka successfully
[Processor] Listening for messages...
[Processor] Processed: Total -> 406277
```

### Consumer
```
[Consumer] Connected to Kafka successfully
[Consumer] Connected to MongoDB successfully
[Consumer] Waiting for messages...
Stored: Total -> 406277 (ID: 68e2018c846fa4a509d05683)
```

## Data Verification

### Option 1: MongoDB CLI
```bash
# Connect to MongoDB
docker exec -it mongodb mongosh

# Use the database
use disabled_population

# Count documents
db.maharashtra.countDocuments()

# View sample documents
db.maharashtra.find().limit(5).pretty()

# Exit MongoDB shell
exit
```

### Option 2: MongoDB Compass (GUI)
1. **Download MongoDB Compass**: https://www.mongodb.com/products/compass
2. **Connection String**: `mongodb://localhost:27017`
3. **Database**: `disabled_population`
4. **Collection**: `maharashtra`
5. **Verify**: Real-time data ingestion and document structure

### Check Kafka Topics
```bash
# List topics
docker exec pipeline_project-kafka-1 kafka-topics --list --bootstrap-server localhost:9092

# View messages in raw topic
docker exec pipeline_project-kafka-1 kafka-console-consumer --topic api-raw-data --bootstrap-server localhost:9092 --from-beginning --max-messages 5

# View messages in processed topic
docker exec pipeline_project-kafka-1 kafka-console-consumer --topic api-processed-data --bootstrap-server localhost:9092 --from-beginning --max-messages 5
```

## Configuration

### API Configuration
- **API URL**: Government of India Disabled Population Data API
- **Fetch Interval**: 2 seconds per record
- **Data Source**: All available records (no limit)

### Kafka Configuration
- **Bootstrap Servers**: localhost:9092
- **Raw Data Topic**: `api-raw-data`
- **Processed Data Topic**: `api-processed-data`

### MongoDB Configuration
- **Host**: localhost:27017
- **Database**: `disabled_population`
- **Collection**: `maharashtra`

## Data Schema

### Raw Data (from API)
```json
{
  "table_name__1_": "...",
  "state_code__2_": "...",
  "age_group__6_": "Total|0-4|5-9|...",
  "total_number_of_disabled_persons_persons__7_": "406277"
}
```

### Processed Data (stored in MongoDB)
```json
{
  "_id": "ObjectId(...)",
  "table_name": "...",
  "state_code": "...",
  "age_group": "Total",
  "total_disabled_persons": "406277",
  "timestamp": 1728123456.789
}
```

## Error Handling

- **Connection Retries**: All components retry connections up to 5 times
- **Error Logging**: Detailed error messages with component identification
- **Graceful Shutdown**: Press Ctrl+C to stop any component safely

## Troubleshooting

### Common Issues

1. **Port Already in Use**
   ```bash
   docker-compose down
   docker ps -a  # Check for other containers
   docker-compose up -d
   ```

2. **Kafka Connection Failed**
   - Wait 30-60 seconds after starting Docker services
   - Check logs: `docker logs pipeline_project-kafka-1`

3. **API Rate Limiting**
   - The producer waits 2 seconds between requests automatically
   - This is normal behavior to avoid overwhelming the API

4. **MongoDB Connection Issues**
   - Check logs: `docker logs mongodb`
   - Ensure port 27017 is available

### Logs and Monitoring

```bash
# View Docker service logs
docker-compose logs kafka
docker-compose logs mongodb
docker-compose logs zookeeper

# Check service status
docker-compose ps

# View resource usage
docker stats
```

## Stopping the Pipeline

1. **Stop Python components**: Press `Ctrl+C` in each terminal
2. **Stop Docker services**: `docker-compose down`

## Project Structure

```
pipeline_project/
├── producer.py          # Data producer from API
├── process.py           # Data transformation processor  
├── consumer.py          # Data consumer to MongoDB
├── docker-compose.yaml  # Infrastructure services
├── requirements.txt     # Python dependencies
├── README.md           # This file
└── venv/               # Virtual environment (optional)
```

## Features

✅ **Real-time Processing**: Streaming data pipeline with 2-second intervals  
✅ **Error Handling**: Robust retry logic and error recovery  
✅ **Scalable**: Kafka-based architecture supports horizontal scaling  
✅ **Persistent Storage**: MongoDB with automatic indexing  
✅ **Monitoring**: Detailed logging for all components  
✅ **Data Validation**: Input validation and schema enforcement  

## License

This project is for educational purposes as part of SQL Honors coursework.