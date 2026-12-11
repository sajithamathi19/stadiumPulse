import json
import random
import time
from datetime import datetime, timedelta
from faker import Faker
from confluent_kafka import Producer

fake = Faker()

producer = Producer({
    'bootstrap.servers': 'localhost:9092',
    'client.id': 'stadium-simulator'
})

def delivery_report(err, msg):
    if err is not None:
        print(f"Message delivery failed: {err}")
    else:
        print(f"Message delivered to {msg.topic()} partition {msg.partition()}")

def generate_pos_event():
    return {
        "event_id": fake.uuid4(),
        "event_type": "pos_transaction",
        "timestamp": datetime.now().isoformat(),
        "fan_id": random.randint(1000, 9999),
        "section": random.randint(101, 148),
        "stand_id": random.choice(["A1", "B2", "C1", "D3", "E2"]),
        "item": random.choice(["beer", "hot dog", "nachos", "soda", "pretzel"]),
        "quantity": random.randint(1, 4),
        "price": round(random.uniform(4.50, 14.00), 2),
        "payment_method": random.choice(["card", "cash", "app"])
    }

def generate_gate_scan_event():
    return {
        "event_id": fake.uuid4(),
        "event_type": "gate_scan",
        "timestamp": datetime.now().isoformat(),
        "fan_id": random.randint(1000, 9999),
        "gate": random.choice(["Gate A", "Gate B", "Gate C", "Gate D"]),
        "section_assigned": random.randint(101, 148),
        "ticket_type": random.choice(["season", "single", "group"]),
        "entry_status": random.choice(["valid", "valid", "valid", "invalid"])
    }

SECTIONS = list(range(101, 149))
SECTION_CAPACITY = 200
SECTIONS_PER_TICK = 6  # 48 sections / 6 = every section refreshed every ~16s, inside the 60s Redis TTL
# Each section drifts from its last value instead of jumping randomly, so the live heatmap looks realistic.
_section_density = {s: random.uniform(15, 92) for s in SECTIONS}  # a few hot sections, like a real game
_next_section = 0


def generate_section_occupancy_event(section=None):
    global _next_section
    if section is None:
        section = SECTIONS[_next_section % len(SECTIONS)]
        _next_section += 1
    density = min(100.0, max(0.0, _section_density[section] + random.uniform(-6, 6)))
    _section_density[section] = density
    return {
        "event_id": fake.uuid4(),
        "event_type": "section_occupancy",
        "timestamp": datetime.now().isoformat(),
        "section": section,
        "capacity": SECTION_CAPACITY,
        "current_count": round(density * SECTION_CAPACITY / 100),
        "density_pct": round(density, 1)
    }

def generate_weather_event():
    return {
        "event_id": fake.uuid4(),
        "event_type": "weather",
        "timestamp": datetime.now().isoformat(),
        "temperature_f": round(random.uniform(35, 95), 1),
        "humidity_pct": round(random.uniform(20, 90), 1),
        "condition": random.choice(["clear", "cloudy", "rainy", "windy"]),
        "wind_mph": round(random.uniform(0, 25), 1)
    }

def generate_city_event():
    return {
        "event_id": fake.uuid4(),
        "event_type": "city_event",
        "timestamp": datetime.now().isoformat(),
        "event_name": random.choice([
            "Concert at MSG",
            "Yankees Game",
            "Broadway Show",
            "Marathon",
            "No competing event"
        ]),
        "distance_miles": round(random.uniform(0.5, 10), 1),
        "expected_attendance": random.randint(1000, 50000)
    }

def maybe_duplicate(event):
    if random.random() < 0.03:
        return event
    return None

def maybe_late_arrival(event):
    if random.random() < 0.05:
        late_event = event.copy()
        seconds_late = random.randint(30, 300)
        original_time = datetime.fromisoformat(event['timestamp'])
        late_time = original_time - timedelta(seconds=seconds_late)
        late_event['timestamp'] = late_time.isoformat()
        late_event['processing_time'] = datetime.now().isoformat()
        return late_event
    return None

def send_event(topic, event):
    producer.produce(
        topic=topic,
        key=str(event.get('fan_id', event.get('section', 'system'))),
        value=json.dumps(event),
        callback=delivery_report
    )
    producer.poll(0)

    duplicate = maybe_duplicate(event)
    if duplicate:
        producer.produce(
            topic=topic,
            key=str(event.get('fan_id', event.get('section', 'system'))),
            value=json.dumps(duplicate),
            callback=delivery_report
        )
        producer.poll(0)

    late = maybe_late_arrival(event)
    if late:
        producer.produce(
            topic=topic,
            key=str(late.get('fan_id', late.get('section', 'system'))),
            value=json.dumps(late),
            callback=delivery_report
        )
        producer.poll(0)

def main():
    print("Stadium simulator starting...")
    print("Sending events to 5 Kafka topics")
    print("3% duplicate injection active")
    print("5% late arrival injection active")
    print("Press CTRL+C to stop")
    print("-" * 50)

    events_sent = 0
    duplicates_sent = 0
    late_arrivals_sent = 0

    while True:
        try:
            pos_event = generate_pos_event()
            send_event('pos-transactions', pos_event)
            events_sent += 1
            print(f"[POS] Fan {pos_event['fan_id']} bought "
                  f"{pos_event['quantity']} {pos_event['item']} "
                  f"at stand {pos_event['stand_id']} "
                  f"for ${pos_event['price']} "
                  f"at {pos_event['timestamp']}")

            gate_event = generate_gate_scan_event()
            send_event('gate-scans', gate_event)
            events_sent += 1
            print(f"[GATE] Fan {gate_event['fan_id']} entered "
                  f"through {gate_event['gate']} "
                  f"with {gate_event['ticket_type']} ticket "
                  f"status: {gate_event['entry_status']}")

            for _ in range(SECTIONS_PER_TICK):
                occupancy_event = generate_section_occupancy_event()
                send_event('section-occupancy', occupancy_event)
                events_sent += 1
                print(f"[OCC] Section {occupancy_event['section']} "
                      f"at {occupancy_event['density_pct']}% capacity "
                      f"({occupancy_event['current_count']}/{SECTION_CAPACITY} fans)")

            weather_event = generate_weather_event()
            send_event('weather', weather_event)
            events_sent += 1
            print(f"[WTHR] {weather_event['condition'].upper()} "
                  f"{weather_event['temperature_f']}F "
                  f"wind {weather_event['wind_mph']}mph")

            city_event = generate_city_event()
            send_event('city-events', city_event)
            events_sent += 1
            print(f"[CITY] Nearby: {city_event['event_name']} "
                  f"({city_event['distance_miles']} miles away)")

            print(f"--- Total events sent: {events_sent} ---")
            print()

            time.sleep(2)

        except KeyboardInterrupt:
            print("\nSimulator stopped.")
            break

    producer.flush()
    print(f"Total events sent: {events_sent}")


if __name__ == "__main__":
    main()