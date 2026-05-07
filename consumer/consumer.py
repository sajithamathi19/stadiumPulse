import json
import logging
from datetime import datetime
from confluent_kafka import Consumer, KafkaError
from clickhouse_driver import Client
import redis

# --- LOGGING SETUP ---
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s'
)
logger = logging.getLogger(__name__)

# --- KAFKA CONSUMER SETUP ---
consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'stadium-consumer-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
})

# --- CLICKHOUSE CONNECTION ---
clickhouse = Client(
    host='localhost',
    port=9000,
    database='stadiumdb'
)

# --- REDIS CONNECTION ---
redis_client = redis.Redis(
    host='localhost',
    port=6379,
    decode_responses=True
)

# --- TOPICS TO SUBSCRIBE TO ---
TOPICS = [
    'pos-transactions',
    'gate-scans',
    'section-occupancy',
    'weather',
    'city-events'
]

# --- DEDUPLICATION CACHE ---
seen_event_ids = set()
# --- CLICKHOUSE WRITE FUNCTIONS ---

def write_pos_to_clickhouse(event):
    clickhouse.execute(
        'INSERT INTO pos_transactions VALUES',
        [{
            'event_id': event['event_id'],
            'event_type': event['event_type'],
            'timestamp': datetime.fromisoformat(event['timestamp']),
            'processing_time': datetime.now(),
            'fan_id': event['fan_id'],
            'section': event['section'],
            'stand_id': event['stand_id'],
            'item': event['item'],
            'quantity': event['quantity'],
            'price': event['price'],
            'payment_method': event['payment_method'],
            'is_duplicate': 0,
            'is_late_arrival': 1 if 'processing_time' in event else 0
        }]
    )

def write_gate_to_clickhouse(event):
    clickhouse.execute(
        'INSERT INTO gate_scans VALUES',
        [{
            'event_id': event['event_id'],
            'event_type': event['event_type'],
            'timestamp': datetime.fromisoformat(event['timestamp']),
            'processing_time': datetime.now(),
            'fan_id': event['fan_id'],
            'gate': event['gate'],
            'section_assigned': event['section_assigned'],
            'ticket_type': event['ticket_type'],
            'entry_status': event['entry_status'],
            'is_duplicate': 0,
            'is_late_arrival': 1 if 'processing_time' in event else 0
        }]
    )

def write_occupancy_to_clickhouse(event):
    clickhouse.execute(
        'INSERT INTO section_occupancy VALUES',
        [{
            'event_id': event['event_id'],
            'event_type': event['event_type'],
            'timestamp': datetime.fromisoformat(event['timestamp']),
            'processing_time': datetime.now(),
            'section': event['section'],
            'capacity': event['capacity'],
            'current_count': event['current_count'],
            'density_pct': event['density_pct'],
            'is_duplicate': 0,
            'is_late_arrival': 1 if 'processing_time' in event else 0
        }]
    )

def write_weather_to_clickhouse(event):
    clickhouse.execute(
        'INSERT INTO weather_events VALUES',
        [{
            'event_id': event['event_id'],
            'event_type': event['event_type'],
            'timestamp': datetime.fromisoformat(event['timestamp']),
            'processing_time': datetime.now(),
            'temperature_f': event['temperature_f'],
            'humidity_pct': event['humidity_pct'],
            'condition': event['condition'],
            'wind_mph': event['wind_mph'],
            'is_duplicate': 0,
            'is_late_arrival': 1 if 'processing_time' in event else 0
        }]
    )

def write_city_to_clickhouse(event):
    clickhouse.execute(
        'INSERT INTO city_events VALUES',
        [{
            'event_id': event['event_id'],
            'event_type': event['event_type'],
            'timestamp': datetime.fromisoformat(event['timestamp']),
            'processing_time': datetime.now(),
            'event_name': event['event_name'],
            'distance_miles': event['distance_miles'],
            'expected_attendance': event['expected_attendance'],
            'is_duplicate': 0,
            'is_late_arrival': 1 if 'processing_time' in event else 0
        }]
    )

# --- REDIS WRITE FUNCTIONS ---

def update_redis_section(event):
    key = f"section:{event['section']}:live"
    value = json.dumps({
        'section': event['section'],
        'density_pct': event['density_pct'],
        'current_count': event['current_count'],
        'capacity': event['capacity'],
        'timestamp': event['timestamp']
    })
    redis_client.setex(key, 60, value)
    logger.info(f"Redis updated: section {event['section']} at {event['density_pct']}% density")

def update_redis_stand(event):
    key = f"stand:{event['stand_id']}:live"
    existing = redis_client.get(key)
    if existing:
        data = json.loads(existing)
        data['total_sales'] = data.get('total_sales', 0) + (event['price'] * event['quantity'])
        data['last_item'] = event['item']
        data['last_timestamp'] = event['timestamp']
    else:
        data = {
            'stand_id': event['stand_id'],
            'total_sales': event['price'] * event['quantity'],
            'last_item': event['item'],
            'last_timestamp': event['timestamp']
        }
    redis_client.setex(key, 60, json.dumps(data))
    logger.info(f"Redis updated: stand {event['stand_id']} total sales ${data['total_sales']:.2f}")

    # --- EVENT PROCESSOR ---

def process_event(topic, event):

    event_id = event.get('event_id')
    if not event_id:
        logger.warning(f"Event missing event_id from topic {topic} - skipping")
        return

    if event_id in seen_event_ids:
        logger.warning(f"Duplicate event detected: {event_id} - skipping")
        return

    seen_event_ids.add(event_id)

    is_late = 'processing_time' in event
    if is_late:
        logger.info(f"Late arrival detected: {event_id} "
                    f"original timestamp {event['timestamp']}")

    try:
        if topic == 'pos-transactions':
            write_pos_to_clickhouse(event)
            update_redis_stand(event)
            logger.info(f"POS event processed: Fan {event['fan_id']} "
                       f"bought {event['item']} at stand {event['stand_id']}")

        elif topic == 'gate-scans':
            write_gate_to_clickhouse(event)
            logger.info(f"Gate event processed: Fan {event['fan_id']} "
                       f"entered {event['gate']} status {event['entry_status']}")

        elif topic == 'section-occupancy':
            write_occupancy_to_clickhouse(event)
            update_redis_section(event)
            logger.info(f"Occupancy event processed: Section {event['section']} "
                       f"at {event['density_pct']}%")

        elif topic == 'weather':
            write_weather_to_clickhouse(event)
            logger.info(f"Weather event processed: "
                       f"{event['condition']} {event['temperature_f']}F")

        elif topic == 'city-events':
            write_city_to_clickhouse(event)
            logger.info(f"City event processed: {event['event_name']}")

    except Exception as e:
        logger.error(f"Failed to process event {event_id} "
                    f"from topic {topic}: {e}")
        raise
    # --- DEAD LETTER QUEUE WRITER ---

def send_to_dlq(raw_message, reason):
    try:
        dlq_data = {
            'raw_value': raw_message,
            'reason': reason,
            'timestamp': datetime.now().isoformat()
        }
        redis_client.lpush('dlq:failed_events', json.dumps(dlq_data))
        redis_client.incr('pipeline:dlq_count')
        logger.error(f"Event sent to DLQ. Reason: {reason}")
    except Exception as e:
        logger.error(f"Failed to write to DLQ: {e}")


# --- MAIN LOOP ---

def main():
    consumer.subscribe(TOPICS)
    logger.info(f"Consumer subscribed to topics: {TOPICS}")
    logger.info("Waiting for events...")

    events_processed = 0
    events_failed = 0

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    logger.info(f"Reached end of partition for {msg.topic()}")
                    continue
                else:
                    logger.error(f"Kafka error: {msg.error()}")
                    continue

            raw_value = msg.value().decode('utf-8')

            try:
                event = json.loads(raw_value)
            except json.JSONDecodeError as e:
                logger.error(f"Malformed JSON received: {e}")
                send_to_dlq(raw_value, f"malformed JSON: {e}")
                events_failed += 1
                consumer.commit(message=msg)
                continue

            try:
                process_event(msg.topic(), event)
                events_processed += 1
                consumer.commit(message=msg)

                redis_client.set('pipeline:last_event', datetime.now().isoformat())
                redis_client.set('pipeline:events_processed', events_processed)

                if events_processed % 10 == 0:
                    lag = redis_client.get('consumer:lag') or '0'
                    logger.info(f"Health check — processed: {events_processed} "
                               f"failed: {events_failed} "
                               f"lag: {lag}ms "
                               f"dlq: {redis_client.get('pipeline:dlq_count') or 0}")

            except Exception as e:
                logger.error(f"Processing failed: {e}")
                send_to_dlq(raw_value, str(e))
                events_failed += 1
                consumer.commit(message=msg)

    except KeyboardInterrupt:
        logger.info("Consumer stopped by user.")

    finally:
        consumer.close()
        logger.info(f"Consumer closed. "
                   f"Total processed: {events_processed} "
                   f"Total failed: {events_failed}")


if __name__ == "__main__":
    main()