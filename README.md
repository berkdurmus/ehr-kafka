# EHR-Kafka FHIR Interoperability Platform

A Clojure-based platform for EHR (Electronic Health Record) interoperability using FHIR (Fast Healthcare Interoperability Resources) and Kafka.

## Overview

This system provides a bridge between different EHR systems by converting proprietary EHR formats to FHIR and vice versa. It uses Apache Kafka as a message broker for reliable, scalable communication between healthcare systems.

Key features:
- REST API for submitting and retrieving EHR and FHIR data
- Kafka-based event streaming for reliable message delivery
- FHIR R4 support using HAPI FHIR
- Functional programming patterns with Clojure thread-last macros (->>)

## Prerequisites

- [Leiningen](https://leiningen.org/) 2.0.0+
- [Apache Kafka](https://kafka.apache.org/) 3.0.0+
- Java 11+

## Installation

1. Clone the repository
```
git clone https://github.com/your-username/ehr-kafka.git
cd ehr-kafka
```

2. Install dependencies
```
lein deps
```

## Running Kafka

Before starting the application, you need to have Kafka running:

```bash
# Start Zookeeper
bin/zookeeper-server-start.sh config/zookeeper.properties

# Start Kafka
bin/kafka-server-start.sh config/server.properties

# Create required topics
bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic ehr-data-topic
bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic fhir-data-topic
```

## Usage

1. Run the application:
```
lein run
```

2. Or build and run the uberjar:
```
lein uberjar
java -jar target/uberjar/ehr-kafka-0.1.0-SNAPSHOT-standalone.jar
```

3. The API server will start on port 8080. You can access the Swagger UI at:
```
http://localhost:8080/api/docs
```

## API Endpoints

### EHR Endpoints
- `GET /api/ehr` - Get all EHR data
- `GET /api/ehr/:id` - Get EHR data by ID
- `POST /api/ehr` - Submit EHR data for conversion to FHIR

### FHIR Endpoints
- `GET /api/fhir` - Get all FHIR resources
- `GET /api/fhir/:resource-type/:id` - Get FHIR resource by type and ID
- `POST /api/fhir` - Submit FHIR resource for conversion to EHR format

## Example

### Submit EHR data

```bash
curl -X POST http://localhost:8080/api/ehr \
  -H "Content-Type: application/json" \
  -d '{
    "type": "patient",
    "data": {
      "id-system": "urn:example:mrn",
      "id-value": "12345",
      "first-name": "John",
      "last-name": "Doe",
      "gender": "male",
      "birth-date": "1970-01-01"
    }
  }'
```

## Architecture

The system uses a functional architecture with Clojure's thread-last macro (->>):

1. EHR data is submitted via API
2. Data is published to Kafka topic
3. Consumer processes the message and converts to FHIR
4. Converted FHIR resource is published to another Kafka topic
5. Results are stored and made available via API

## License

Copyright © 2025

This program and the accompanying materials are made available under the
terms of the Eclipse Public License 2.0 which is available at
http://www.eclipse.org/legal/epl-2.0.
