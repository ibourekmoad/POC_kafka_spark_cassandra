# Streaming POC

## Overview

A proof of concept for streaming functionality.

## Project Structure

```
streaming-poc/
├── spark-jobs/
│   └── streaming_job.py
├── producers/
│   ├── event_producer.py
│   └── test_cassandra.py
└── README.md
```

## Components

### Streaming Job (streaming_job.py)

Apache Spark job that consumes events from Kafka and performs real-time analytics:

- Reads from `user-events` Kafka topic
- Parses event schema (user_id, event_type, product_id, price, timestamp)
- Computes event counts by type
- Calculates user revenue from purchases

### Event Producer (event_producer.py)

Kafka producer that generates sample events:

- Creates random user events with types: page_view, click, add_to_cart, purchase
- Sends events to `user-events` topic at 1-second intervals
- Uses Faker for realistic timestamps

### Cassandra Test (test_cassandra.py)

Query utility for retrieving user events from Cassandra analytics database.

## Setup

### Prerequisites

- Python 3.7+
- Apache Spark 2.4+
- Apache Kafka
- Cassandra
- pip packages: pyspark, kafka-python, faker, cassandra-driver

### Running

```bash
# Start producer
python producers/event_producer.py

# Start streaming job
spark-submit spark-jobs/streaming_job.py

# Query results
python producers/test_cassandra.py
```
