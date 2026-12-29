import json
import requests
import os

REGISTRY_URL = os.getenv(
    "SCHEMA_REGISTRY_URL",
    "http://127.0.0.1:8085"
)

TABLE_SCHEMAS = {
    "cyclists": {
        "cyclist_id": "integer",
        "name": "string",
        "age": "integer",
        "weight_kg": "number",
        "ftp_watts": "integer"
    },
    "activities": {
        "activity_id": "integer",
        "cyclist_id": "integer",
        "activity_type": "string",
        "activity_date": "integer",
        "status": "string"
    },
    "measurements": {
        "measurement_id": "integer",
        "activity_id": "integer",
        "elapsed_sec": "integer",
        "power_w": "integer",
        "heart_rate": "integer",
        "speed_kmh": "number",
        "cadence": "integer"
    }
}


def create_schema(columns):
    primary_key = next(iter(columns))

    properties = {
        name: {
            "type": data_type if name == primary_key
            else [data_type, "null"]
        }
        for name, data_type in columns.items()
    }

    return {
        "$schema": "http://json-schema.org/draft-07/schema#",
        "type": "object",
        "required": ["before", "after", "op", "source", "ts_ms"],
        "properties": {
            "before": {
                "type": ["object", "null"],
                "properties": properties
            },
            "after": {
                "type": ["object", "null"],
                "properties": properties,
                "required": list(columns)
            },
            "op": {
                "type": "string",
                "enum": ["c", "u", "d", "r"]
            },
            "source": {
                "type": "object"
            },
            "ts_ms": {
                "type": "integer"
            }
        },
        "if": {
            "properties": {
                "op": {"const": "d"}
            }
        },
        "then": {
            "properties": {
                "after": {"type": "null"}
            }
        },
        "else": {
            "properties": {
                "after": {"type": "object"}
            }
        }
    }


def register_schema(subject, schema):
    response = requests.post(
        f"{REGISTRY_URL}/subjects/{subject}/versions",
        json={
            "schemaType": "JSON",
            "schema": json.dumps(schema)
        },
        timeout=10
    )

    response.raise_for_status()

    print(
        f"Registered: {subject} | "
        f"Schema ID: {response.json()['id']}"
    )


def main():
    for table, columns in TABLE_SCHEMAS.items():
        subject = f"cycling.public.{table}-value"

        schema = create_schema(columns)

        register_schema(subject, schema)


if __name__ == "__main__":
    main()