import json
from collections import Counter

import requests
from kafka import KafkaConsumer
from jsonschema import Draft7Validator

REGISTRY_URL = "http://localhost:8085"
KAFKA_SERVER = "127.0.0.1:9092"

TOPICS = [
    "cycling.public.cyclists",
    "cycling.public.activities",
    "cycling.public.measurements"
]


def get_schema(topic):
    subject = f"{topic}-value"

    response = requests.get(
        f"{REGISTRY_URL}/subjects/{subject}/versions/latest",
        timeout=10
    )

    response.raise_for_status()

    return json.loads(response.json()["schema"])


def main():
    validators = {
        topic: Draft7Validator(get_schema(topic))
        for topic in TOPICS
    }

    consumer = KafkaConsumer(
        *TOPICS,
        bootstrap_servers=KAFKA_SERVER,
        group_id="cycling-validation-group",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=15000
    )

    valid = 0
    invalid = 0
    operations = Counter()

    print("Kafka consumer started...\n")

    try:
        for message in consumer:
            try:
                event = json.loads(
                    message.value.decode("utf-8")
                )

                validators[message.topic].validate(event)

                valid += 1
                operation = event["op"]
                operations[operation] += 1

                print(
                    f"VALID | "
                    f"Topic: {message.topic} | "
                    f"Offset: {message.offset} | "
                    f"Operation: {operation}"
                )

            except Exception as error:
                invalid += 1
                print(f"INVALID MESSAGE: {error}")

    except KeyboardInterrupt:
        print("\nConsumer stopped manually")

    finally:
        consumer.close()

    print("\n--- VALIDATION SUMMARY ---")
    print(f"Valid messages: {valid}")
    print(f"Invalid messages: {invalid}")
    print(f"Operations: {dict(operations)}")

    if invalid > 0 or valid == 0:
        raise SystemExit(1)


if __name__ == "__main__":
    main()