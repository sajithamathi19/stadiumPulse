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

# ── Live game ────────────────────────────────────────────────────────────────────────────────
# The live feed is "tonight's game" from the same generative model as the 30-game history
# (stadium_model.py): the season is replayed in memory, so the same surviving fans, sections and
# team form carry over. One 2-second tick = one game minute, so a full game (doors to final
# buzzer) streams in ~8 minutes, then the next game starts. LIVE_SAMPLE thins the events so the
# row-by-row consumer is not flooded (a real game is ~10x this volume).
import os  # noqa: E402
import sys  # noqa: E402
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import stadium_model as sm  # noqa: E402

LIVE_SAMPLE = 0.1
GAME_MINUTES = range(-75, 164)
_rng = random.Random()
print("Replaying the simulated season to load fan state...")
_, _games, _, FANS, _results = sm.simulate(random.Random(sm.SEED), keep_events=False)
_game_number = len(_games)


class LiveGame:
    def __init__(self):
        global _game_number
        _game_number += 1
        self.number = _game_number
        form = sum(_results[-5:]) / 5
        self.game = sm.Game(self.number, datetime.now(), _rng, form)
        active = [f for f in FANS if f.churned_after is None]
        self.attending = [f for f in active if _rng.random() < sm.attend_probability(f, self.game)]
        self.by_section = {s: 0 for s in SECTIONS}
        self.scans, self.purchases = [], []
        for f in self.attending:
            self.by_section[f.home_section] += 1
            if _rng.random() < LIVE_SAMPLE:
                self.scans.append((_rng.triangular(-75, 20, -25), f))
            for m in sm.purchase_minutes(_rng, sm.n_purchases(_rng, f, self.game)):
                if _rng.random() < LIVE_SAMPLE:
                    self.purchases.append((m, f))
        self.scans.sort(key=lambda x: x[0])
        self.purchases.sort(key=lambda x: x[0])
        self.minute = GAME_MINUTES.start
        print(f"=== Game {self.number}: {len(self.attending)} fans expected, {self.game.temperature}F "
              f"{self.game.condition}, home form {form:.0%} ===")

    def due(self, events):
        out = []
        while events and events[0][0] < self.minute + 1:
            out.append(events.pop(0)[1])
        return out


_live = None


def live_game():
    global _live
    if _live is None or _live.minute >= GAME_MINUTES.stop:
        _live = LiveGame()
    return _live


def generate_pos_event(fan=None):
    g = live_game()
    fan = fan or _rng.choice(g.attending)
    item = sm.choose_item(_rng, fan, g.game, max(g.minute, -60))
    stand = sm.stand_for_section(fan.home_section) if _rng.random() < 0.8 else _rng.choice(sm.STANDS)
    return {
        "event_id": fake.uuid4(),
        "event_type": "pos_transaction",
        "timestamp": datetime.now().isoformat(),
        "fan_id": fan.fan_id,
        "section": fan.home_section,
        "stand_id": stand,
        "item": item,
        "quantity": 1 + (_rng.random() < (0.45 if item == "beer" else 0.2)) + (_rng.random() < 0.08),
        "price": sm.price_of(item, _rng),
        "payment_method": _rng.choice(sm.PAYMENT)
    }

def generate_gate_scan_event(fan=None):
    g = live_game()
    fan = fan or _rng.choice(g.attending)
    return {
        "event_id": fake.uuid4(),
        "event_type": "gate_scan",
        "timestamp": datetime.now().isoformat(),
        "fan_id": fan.fan_id,
        "gate": sm.gate_for_section(fan.home_section),
        "section_assigned": fan.home_section,
        "ticket_type": fan.ticket_type,
        "entry_status": "valid" if _rng.random() < 0.97 else "invalid"
    }

SECTIONS = sm.SECTIONS
SECTION_CAPACITY = sm.SECTION_CAPACITY
SECTIONS_PER_TICK = 6  # 48 sections / 6 = every section refreshed every ~16s, inside the 60s Redis TTL
_next_section = 0


def generate_section_occupancy_event(section=None):
    global _next_section
    if section is None:
        section = SECTIONS[_next_section % len(SECTIONS)]
        _next_section += 1
    g = live_game()
    # before tip-off the bowl fills up along the gate-arrival curve; then the phase presence applies
    filled = min(1.0, max(0.05, (g.minute + 75) / 75)) if g.minute < 0 else 1.0
    presence = sm.PHASE_PRESENCE.get(sm.phase_of(g.minute), 0.5) if g.minute >= 0 else filled
    count = min(SECTION_CAPACITY, round(g.by_section[section] * presence * _rng.uniform(0.95, 1.02)))
    return {
        "event_id": fake.uuid4(),
        "event_type": "section_occupancy",
        "timestamp": datetime.now().isoformat(),
        "section": section,
        "capacity": SECTION_CAPACITY,
        "current_count": count,
        "density_pct": round(100 * count / SECTION_CAPACITY, 1)
    }

def generate_weather_event():
    g = live_game().game
    return {
        "event_id": fake.uuid4(),
        "event_type": "weather",
        "timestamp": datetime.now().isoformat(),
        "temperature_f": round(g.temperature + _rng.gauss(0, 0.8), 1),
        "humidity_pct": g.humidity,
        "condition": g.condition,
        "wind_mph": g.wind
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

    tick = 0
    while True:
        try:
            g = live_game()
            for fan in g.due(g.scans):
                gate_event = generate_gate_scan_event(fan)
                send_event('gate-scans', gate_event)
                events_sent += 1
                print(f"[GATE] Fan {gate_event['fan_id']} entered through {gate_event['gate']} "
                      f"with {gate_event['ticket_type']} ticket status: {gate_event['entry_status']}")

            for fan in g.due(g.purchases):
                pos_event = generate_pos_event(fan)
                send_event('pos-transactions', pos_event)
                events_sent += 1
                print(f"[POS] Fan {pos_event['fan_id']} bought {pos_event['quantity']} {pos_event['item']} "
                      f"at stand {pos_event['stand_id']} for ${pos_event['price']}")

            for _ in range(SECTIONS_PER_TICK):
                occupancy_event = generate_section_occupancy_event()
                send_event('section-occupancy', occupancy_event)
                events_sent += 1

            if tick % 10 == 0:
                weather_event = generate_weather_event()
                send_event('weather', weather_event)
                city_event = generate_city_event()
                send_event('city-events', city_event)
                events_sent += 2

            print(f"--- game {g.number} minute {g.minute:+d} ({'doors open' if g.minute < -60 else sm.phase_of(g.minute)}), "
                  f"score {g.game.diff_at(g.minute):+d}, total events sent: {events_sent} ---")
            g.minute += 1
            tick += 1
            time.sleep(2)

        except KeyboardInterrupt:
            print("\nSimulator stopped.")
            break

    producer.flush()
    print(f"Total events sent: {events_sent}")


if __name__ == "__main__":
    main()