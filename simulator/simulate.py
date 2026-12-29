import csv
import time
from pathlib import Path
import os
import argparse
import psycopg
from psycopg import sql

DATA_DIR = Path(__file__).resolve().parents[1] / "data"

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "127.0.0.1"),
    "port": int(os.getenv("DB_PORT", "5433")),
    "dbname": os.getenv("DB_NAME", "cycling_db"),
    "user": os.getenv("DB_USER", "cycling"),
    "password": os.getenv("DB_PASSWORD", "cycling")
}

SCHEMAS = {
    "cyclists": {
        "cyclist_id": "INTEGER PRIMARY KEY",
        "name": "TEXT",
        "age": "INTEGER",
        "weight_kg": "REAL",
        "ftp_watts": "INTEGER"
    },

    "activities": {
        "activity_id": "INTEGER PRIMARY KEY",
        "cyclist_id": "INTEGER REFERENCES cyclists(cyclist_id)",
        "activity_type": "TEXT",
        "activity_date": "DATE",
        "status": "TEXT"
    },

    "measurements": {
        "measurement_id": "INTEGER PRIMARY KEY",
        "activity_id": "INTEGER REFERENCES activities(activity_id)",
        "elapsed_sec": "INTEGER",
        "power_w": "INTEGER",
        "heart_rate": "INTEGER",
        "speed_kmh": "REAL",
        "cadence": "INTEGER"
    }
}


def read_csv(filename):
    with open(
        DATA_DIR / filename,
        encoding="utf-8"
    ) as file:
        reader = csv.DictReader(file)
        return reader.fieldnames, list(reader)


def create_table(cursor, table_name, columns):
    schema = SCHEMAS[table_name]

    if set(columns) != set(schema):
        raise ValueError(f"Incorrect columns: {table_name}")

    definitions = [
        sql.SQL("{} {}").format(
            sql.Identifier(column),
            sql.SQL(schema[column])
        )
        for column in columns
    ]

    query = sql.SQL(
        "CREATE TABLE IF NOT EXISTS {} ({})"
    ).format(
        sql.Identifier(table_name),
        sql.SQL(", ").join(definitions)
    )

    cursor.execute(query)
    print(f"Table created or verified: {table_name}")


def insert_row(cursor, table_name, row):
    columns = list(row.keys())

    query = sql.SQL(
        """
        INSERT INTO {} ({})
        VALUES ({})
        ON CONFLICT DO NOTHING
        """
    ).format(
        sql.Identifier(table_name),
        sql.SQL(", ").join(
            map(sql.Identifier, columns)
        ),
        sql.SQL(", ").join(
            sql.Placeholder() for _ in columns
        )
    )

    cursor.execute(
        query,
        [row[column] for column in columns]
    )


def update_activity(cursor, activity_id, status):
    cursor.execute(
        """
        UPDATE activities
        SET status = %s
        WHERE activity_id = %s
        AND status IS DISTINCT FROM %s
        """,
        (status, activity_id, status)
    )


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--init-only",
        action="store_true"
    )

    args = parser.parse_args()

    with psycopg.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cursor:

            # Initialize database tables and reference data
            for table in SCHEMAS:

                columns, rows = read_csv(f"{table}.csv")

                create_table(cursor, table, columns)

                if table != "measurements":
                    for row in rows:
                        insert_row(cursor, table, row)

            conn.commit()

            if args.init_only:
                print("Database initialization completed")
                return

            # Load measurement data
            _, measurements = read_csv("measurements.csv")

            # Retrieve already existing measurement IDs
            cursor.execute(
                "SELECT measurement_id FROM measurements"
            )

            existing_ids = {
                row[0] for row in cursor.fetchall()
            }

            # Group measurements by activity
            activities = {}

            for row in measurements:
                activity_id = row["activity_id"]

                activities.setdefault(
                    activity_id, []
                ).append(row)

            inserted = 0

            for activity_id, rows in activities.items():

                pending = [
                    row for row in rows
                    if int(row["measurement_id"]) not in existing_ids
                ]

                if pending:

                    update_activity(
                        cursor,
                        activity_id,
                        "IN_PROGRESS"
                    )

                    conn.commit()

                    for row in pending:

                        insert_row(
                            cursor,
                            "measurements",
                            row
                        )

                        conn.commit()
                        inserted += 1

                        print(
                            f"Activity: {activity_id} | "
                            f"Power: {row['power_w']} W"
                        )

                        time.sleep(0.02)

                update_activity(
                    cursor,
                    activity_id,
                    "FINISHED"
                )

                conn.commit()

    print(f"Inserted measurements: {inserted}")
    print("Simulation finished")


if __name__ == "__main__":
    main()