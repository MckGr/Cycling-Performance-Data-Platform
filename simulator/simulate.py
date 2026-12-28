import csv
import time
from pathlib import Path

import psycopg
from psycopg import sql

DATA_DIR = Path(__file__).resolve().parents[1] / "data"

DB_CONFIG = {
    "host": "localhost",
    "port": 5433,
    "dbname": "cycling_db",
    "user": "cycling",
    "password": "cycling"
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
        """,
        (status, activity_id)
    )


def main():
    with psycopg.connect(**DB_CONFIG) as conn:
        with conn.cursor() as cursor:

            for table in SCHEMAS:
                columns, rows = read_csv(f"{table}.csv")

                create_table(cursor, table, columns)

                if table != "measurements":
                    for row in rows:
                        insert_row(cursor, table, row)

            conn.commit()

            _, measurements = read_csv("measurements.csv")

            current_activity = None

            for row in measurements:
                activity_id = row["activity_id"]

                if activity_id != current_activity:

                    if current_activity is not None:
                        update_activity(
                            cursor,
                            current_activity,
                            "FINISHED"
                        )

                    current_activity = activity_id

                    update_activity(
                        cursor,
                        activity_id,
                        "IN_PROGRESS"
                    )

                insert_row(cursor, "measurements", row)
                conn.commit()

                print(
                    f"Activity: {activity_id} | "
                    f"Power: {row['power_w']} W | "
                    f"HR: {row['heart_rate']} bpm"
                )

                time.sleep(0.02)

            if current_activity is not None:
                update_activity(
                    cursor,
                    current_activity,
                    "FINISHED"
                )

            conn.commit()

    print("Simulation finished")


if __name__ == "__main__":
    main()