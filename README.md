# Kafka Appointment Event Producer

This application continuously produces appointment events to a Kafka topic.

## Prerequisites

*   Docker
*   Docker Compose (optional)
*   A Kafka cluster with SASL/SCRAM-SHA-512 authentication enabled

## Configuration

The application reads configuration from environment variables.  Create a `.env` file in the same directory as the `docker-compose.yml` or set environment variables directly.

### Environment Variables

*   `BOOTSTRAP_SERVERS`: Kafka bootstrap servers (e.g., `your_bootstrap_servers:9092`).
*   `SASL_USERNAME`: SASL username.
*   `SASL_PASSWORD`: SASL password.
*   `OUTPUT_TOPIC`: Kafka topic to produce appointment events to (e.g., `appointment_events`).
*   `DLQ_TOPIC`: Kafka dead-letter topic for failed messages (optional, defaults to `appointment_events_dlq`).
*   `RETRY_MAX_ATTEMPTS`: Maximum number of retry attempts for sending a message (optional, defaults to 3).
*   `RETRY_BACKOFF_BASE`: Base for exponential backoff in seconds (optional, defaults to 2).

## Usage

### Building the Docker Image

```bash
docker build -t appointment-producer .
```

### Running the Docker Container

```bash
docker run --env-file .env appointment-producer
```

### Using Docker Compose (Optional)

Create a `docker-compose.yml` file:

```yaml
version: "3.8"
services:
  producer:
    image: appointment-producer
    build: .
    env_file: .env
```

Then run:

```bash
docker-compose up
```

## Notes

*   The application simulates the generation of `appointment_created` and `appointment_cancelled` events.
*   It maintains an in-memory workload map for each doctor.
*   It includes retry logic with exponential backoff and a dead-letter topic for failed messages.
