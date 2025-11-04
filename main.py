
import json
import os
import time
import uuid
import random
from datetime import datetime, timedelta
from kafka import KafkaProducer
from kafka.errors import KafkaError
from dotenv import load_dotenv

load_dotenv()

# Configuration from environment variables
BOOTSTRAP_SERVERS = os.getenv("BOOTSTRAP_SERVERS")
SASL_USERNAME = os.getenv("SASL_USERNAME")
SASL_PASSWORD = os.getenv("SASL_PASSWORD")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC")
DLQ_TOPIC = os.getenv("DLQ_TOPIC", "dead-letter-topic")  # Default DLQ topic
RETRY_MAX_ATTEMPTS = int(os.getenv("RETRY_MAX_ATTEMPTS", "3"))  # type: ignore # Default retry attempts
RETRY_BACKOFF_BASE = int(os.getenv("RETRY_BACKOFF_BASE", "2")) # type: ignore # Default backoff base in seconds

# Kafka Producer Configuration
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    sasl_plain_username=SASL_USERNAME,
    sasl_plain_password=SASL_PASSWORD,
    security_protocol="SASL_PLAINTEXT",
    sasl_mechanism="SCRAM-SHA-512",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    retries=3,  # Initial retries for KafkaProducer
    api_version=(0, 11, 5), #added to remove a warning
)


# In-memory workload map (doctor_id: workload)
doctor_workload = {}


def generate_appointment_event(event_type):
    if event_type == "appointment_created":
        return {
            "event_type": "appointment_created",
            "appointment_id": str(uuid.uuid4()),
            "patient_id": str(uuid.uuid4()),
            "doctor_id": str(uuid.uuid4()),
            "doctor_name": f"Dr. {str(uuid.uuid4())[:8]}",
            "scheduled_time": (datetime.now() + timedelta(days=random.randint(1, 30))).isoformat(),
            "department": random.choice(["Oncology", "Cardiology", "Neurology"]),
            "reason": "Regular checkup",
            "status": "scheduled",
        }
    elif event_type == "appointment_cancelled":
        return {
            "event_type": "appointment_cancelled",
            "appointment_id": str(uuid.uuid4()),
            "patient_id": str(uuid.uuid4()),
            "cancellation_time": datetime.now().isoformat(),
            "reason": "Patient cancelled",
            "status": "cancelled",
        }
    else:
        return None


def update_workload(event):
    if event["event_type"] == "appointment_created":
        doctor_id = event["doctor_id"]
        if doctor_id in doctor_workload:
            doctor_workload[doctor_id] += 1
        else:
            doctor_workload[doctor_id] = 1
    elif event["event_type"] == "appointment_cancelled":
        doctor_id = event.get("doctor_id")  # doctor_id might not be present in cancelled event
        if doctor_id and doctor_id in doctor_workload:
            doctor_workload[doctor_id] -= 1
            if doctor_workload[doctor_id] < 0:
                doctor_workload[doctor_id] = 0  # Avoid negative workload


def send_to_kafka(topic, message, attempt=0):
    try:
        producer.send(topic, value=message).get(timeout=10)  # Added timeout
        print(f"Message sent successfully to topic {topic}: {message}")
    except KafkaError as e:
        print(f"Failed to send message: {e}")
        if attempt < RETRY_MAX_ATTEMPTS:
            backoff_seconds = RETRY_BACKOFF_BASE * (2 ** attempt)
            print(f"Retrying in {backoff_seconds} seconds...")
            time.sleep(backoff_seconds)
            send_to_kafka(topic, message, attempt + 1)
        else:
            print(f"Max retries reached. Sending to DLQ topic: {DLQ_TOPIC}")
            send_to_kafka(DLQ_TOPIC, message) # Send to DLQ without retry

if __name__ == "__main__":
    while True:
        event_type = random.choice(["appointment_created", "appointment_cancelled"])
        event = generate_appointment_event(event_type)

        if event:
            update_workload(event)
            print(f"Current doctor workload: {doctor_workload}")
            send_to_kafka(OUTPUT_TOPIC, event)

        time.sleep(random.randint(1, 5))  # Simulate event generation interval
