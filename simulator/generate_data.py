import csv
import random
from pathlib import Path
from datetime import date

random.seed(42)

DATA_DIR = Path(__file__).resolve().parents[1] / "data"
DATA_DIR.mkdir(exist_ok=True)

NUM_CYCLISTS = 10
NUM_ACTIVITIES = 20
MEASUREMENTS_PER_ACTIVITY = 100


def save_csv(filename, rows):
    path = DATA_DIR / filename

    with open(path, "w", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(
            file,
            fieldnames=rows[0].keys()
        )
        writer.writeheader()
        writer.writerows(rows)

    print(f"{filename}: {len(rows)} records")


def generate_cyclists():
    cyclists = []

    for i in range(1, NUM_CYCLISTS + 1):
        cyclists.append({
            "cyclist_id": i,
            "name": f"Cyclist_{i}",
            "age": random.randint(18, 60),
            "weight_kg": round(random.uniform(55, 95), 1),
            "ftp_watts": random.randint(150, 350)
        })

    return cyclists


def generate_activities():
    activities = []

    for i in range(1, NUM_ACTIVITIES + 1):
        activities.append({
            "activity_id": i,
            "cyclist_id": random.randint(1, NUM_CYCLISTS),
            "activity_type": random.choice([
                "Endurance",
                "Intervals",
                "Recovery",
                "Tempo"
            ]),
            "activity_date": date.today().isoformat(),
            "status": "REGISTERED"
        })

    return activities


def generate_measurements(activities):
    measurements = []
    measurement_id = 1

    for activity in activities:
        for second in range(MEASUREMENTS_PER_ACTIVITY):
            measurements.append({
                "measurement_id": measurement_id,
                "activity_id": activity["activity_id"],
                "elapsed_sec": second,
                "power_w": random.randint(100, 350),
                "heart_rate": random.randint(110, 185),
                "speed_kmh": round(
                    random.uniform(20, 45), 1
                ),
                "cadence": random.randint(70, 105)
            })

            measurement_id += 1

    return measurements


def main():
    cyclists = generate_cyclists()
    activities = generate_activities()
    measurements = generate_measurements(activities)

    save_csv("cyclists.csv", cyclists)
    save_csv("activities.csv", activities)
    save_csv("measurements.csv", measurements)


if __name__ == "__main__":
    main()