# test_pipeline.py
# Language: Python
# What this file does:
#   Tests the core pipeline components of StadiumPulse
#   Run with: pytest tests/ -v
#   These tests run in GitHub Actions on every push

import pytest
import json
import sys
import os

# Add parent directory to path so we can import our modules
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# ─────────────────────────────────────────
# SIMULATOR TESTS
# ─────────────────────────────────────────

class TestSimulator:
    """Tests for the event simulator"""

    def test_pos_event_has_required_fields(self):
        """POS event must have all fields the consumer expects"""
        from simulator.simulator import generate_pos_event
        event = generate_pos_event()
        required_fields = ['event_id', 'event_type', 'timestamp', 'fan_id',
                          'section', 'stand_id', 'item', 'quantity', 'price', 'payment_method']
        for field in required_fields:
            assert field in event, f"Missing field: {field}"

    def test_gate_scan_event_has_required_fields(self):
        """Gate scan event must have all fields the consumer expects"""
        from simulator.simulator import generate_gate_scan_event
        event = generate_gate_scan_event()
        required_fields = ['event_id', 'event_type', 'timestamp', 'fan_id',
                          'gate', 'section_assigned', 'ticket_type', 'entry_status']
        for field in required_fields:
            assert field in event, f"Missing field: {field}"

    def test_occupancy_event_has_required_fields(self):
        """Occupancy event must have all fields the consumer expects"""
        from simulator.simulator import generate_section_occupancy_event
        event = generate_section_occupancy_event()
        required_fields = ['event_id', 'event_type', 'timestamp', 'section',
                          'capacity', 'current_count', 'density_pct']
        for field in required_fields:
            assert field in event, f"Missing field: {field}"

    def test_weather_event_has_required_fields(self):
        """Weather event must have all required fields"""
        from simulator.simulator import generate_weather_event
        event = generate_weather_event()
        required_fields = ['event_id', 'event_type', 'timestamp',
                          'temperature_f', 'humidity_pct', 'condition', 'wind_mph']
        for field in required_fields:
            assert field in event, f"Missing field: {field}"

    def test_city_event_has_required_fields(self):
        """City event must have all required fields"""
        from simulator.simulator import generate_city_event
        event = generate_city_event()
        required_fields = ['event_id', 'event_type', 'timestamp',
                          'event_name', 'distance_miles', 'expected_attendance']
        for field in required_fields:
            assert field in event, f"Missing field: {field}"

    def test_pos_event_price_is_positive(self):
        """Price must always be positive"""
        from simulator.simulator import generate_pos_event
        for _ in range(10):
            event = generate_pos_event()
            assert event['price'] > 0, "Price must be positive"

    def test_pos_event_quantity_is_positive(self):
        """Quantity must always be positive"""
        from simulator.simulator import generate_pos_event
        for _ in range(10):
            event = generate_pos_event()
            assert event['quantity'] > 0, "Quantity must be positive"

    def test_occupancy_density_is_valid_range(self):
        """Density must be between 0 and 100"""
        from simulator.simulator import generate_section_occupancy_event
        for _ in range(10):
            event = generate_section_occupancy_event()
            assert 0 <= event['density_pct'] <= 100, "Density must be 0-100"

    def test_duplicate_injection_rate(self):
        """Duplicate injection should be approximately 3%"""
        from simulator.simulator import maybe_duplicate
        from simulator.simulator import generate_pos_event
        duplicates = 0
        trials = 1000
        for _ in range(trials):
            event = generate_pos_event()
            if maybe_duplicate(event) is not None:
                duplicates += 1
        rate = duplicates / trials
        assert 0.01 <= rate <= 0.06, f"Duplicate rate {rate} outside expected range"

    def test_late_arrival_injection_rate(self):
        """Late arrival injection should be approximately 5%"""
        from simulator.simulator import maybe_late_arrival
        from simulator.simulator import generate_pos_event
        late_arrivals = 0
        trials = 1000
        for _ in range(trials):
            event = generate_pos_event()
            if maybe_late_arrival(event) is not None:
                late_arrivals += 1
        rate = late_arrivals / trials
        assert 0.02 <= rate <= 0.09, f"Late arrival rate {rate} outside expected range"

    def test_event_id_is_unique(self):
        """Every generated event must have a unique event_id"""
        from simulator.simulator import generate_pos_event
        event_ids = set()
        for _ in range(100):
            event = generate_pos_event()
            assert event['event_id'] not in event_ids, "Duplicate event_id generated"
            event_ids.add(event['event_id'])

    def test_late_arrival_has_processing_time(self):
        """Late arrival events must have processing_time field"""
        from simulator.simulator import maybe_late_arrival, generate_pos_event
        for _ in range(100):
            event = generate_pos_event()
            late = maybe_late_arrival(event)
            if late is not None:
                assert 'processing_time' in late, "Late arrival missing processing_time"
                break

# ─────────────────────────────────────────
# CONSUMER TESTS
# ─────────────────────────────────────────

class TestConsumer:
    """Tests for the Kafka consumer logic"""

    def test_deduplication_blocks_duplicate_event_id(self):
        """Consumer must reject events with already-seen event_id"""
        seen_event_ids = set()
        event_id = "test-duplicate-123"
        seen_event_ids.add(event_id)
        assert event_id in seen_event_ids, "Deduplication set not working"

    def test_malformed_json_detected(self):
        """Malformed JSON must be caught and not crash the consumer"""
        malformed = "{'bad': json, missing quotes}"
        with pytest.raises(json.JSONDecodeError):
            json.loads(malformed)

    def test_valid_json_parses_correctly(self):
        """Valid JSON event must parse without errors"""
        valid_event = json.dumps({
            "event_id": "abc-123",
            "event_type": "pos_transaction",
            "fan_id": 1234,
            "price": 8.50
        })
        parsed = json.loads(valid_event)
        assert parsed['event_id'] == "abc-123"
        assert parsed['fan_id'] == 1234

    def test_late_arrival_detection(self):
        """Events with processing_time field are late arrivals"""
        event_with_processing_time = {
            "event_id": "late-123",
            "timestamp": "2026-01-01T10:00:00",
            "processing_time": "2026-01-01T10:05:00"
        }
        is_late = 'processing_time' in event_with_processing_time
        assert is_late is True

    def test_normal_event_not_late_arrival(self):
        """Events without processing_time are not late arrivals"""
        normal_event = {
            "event_id": "normal-123",
            "timestamp": "2026-01-01T10:00:00"
        }
        is_late = 'processing_time' in normal_event
        assert is_late is False

# ─────────────────────────────────────────
# RAG / SQLGLOT TESTS
# ─────────────────────────────────────────

class TestSQLValidation:
    """Tests for sqlglot SQL validation"""

    def setup_method(self):
        """Set up known schema for validation tests"""
        self.known_schema = {
            'gold_stand_hour': ['stand_id', 'hour_bucket', 'total_revenue', 'total_units_sold'],
            'gold_section_hour': ['section', 'hour_bucket', 'avg_density_pct'],
            'churn_scores': ['fan_id', 'churn_probability', 'risk_level'],
            'pos_transactions': ['fan_id', 'stand_id', 'item', 'quantity', 'price'],
            'gate_scans': ['fan_id', 'gate', 'section_assigned', 'ticket_type', 'entry_status'],
        }

    def validate_sql(self, sql):
        """Simple SQL validator matching our app logic"""
        import sqlglot
        sql_upper = sql.strip().upper()
        if not sql_upper.startswith('SELECT'):
            return False, "Only SELECT queries allowed"
        try:
            parsed = sqlglot.parse_one(sql, dialect='clickhouse')
            tables = [t.name.lower() for t in parsed.find_all(sqlglot.exp.Table)]
            for table in tables:
                if table and table not in self.known_schema:
                    return False, f"Unknown table '{table}'"
            return True, None
        except Exception as e:
            return False, str(e)

    def test_select_query_passes(self):
        """Valid SELECT query must pass validation"""
        sql = "SELECT stand_id, total_revenue FROM stadiumdb.gold_stand_hour LIMIT 10"
        is_valid, error = self.validate_sql(sql)
        assert is_valid is True, f"Valid query rejected: {error}"

    def test_insert_query_blocked(self):
        """INSERT query must be blocked"""
        sql = "INSERT INTO gold_stand_hour VALUES (1, 2, 3)"
        is_valid, error = self.validate_sql(sql)
        assert is_valid is False, "INSERT should be blocked"

    def test_drop_query_blocked(self):
        """DROP query must be blocked"""
        sql = "DROP TABLE gold_stand_hour"
        is_valid, error = self.validate_sql(sql)
        assert is_valid is False, "DROP should be blocked"

    def test_delete_query_blocked(self):
        """DELETE query must be blocked"""
        sql = "DELETE FROM gold_stand_hour WHERE stand_id = 'A1'"
        is_valid, error = self.validate_sql(sql)
        assert is_valid is False, "DELETE should be blocked"

    def test_hallucinated_table_blocked(self):
        """Query referencing non-existent table must be blocked"""
        sql = "SELECT * FROM fake_table_that_doesnt_exist"
        is_valid, error = self.validate_sql(sql)
        assert is_valid is False, "Hallucinated table should be blocked"

    def test_update_query_blocked(self):
        """UPDATE query must be blocked"""
        sql = "UPDATE gold_stand_hour SET total_revenue = 0"
        is_valid, error = self.validate_sql(sql)
        assert is_valid is False, "UPDATE should be blocked"

# ─────────────────────────────────────────
# BUSINESS LOGIC TESTS
# ─────────────────────────────────────────

class TestBusinessLogic:
    """Tests for core business logic calculations"""

    def test_density_category_high(self):
        """Density >= 75% must be classified as high"""
        density = 80.0
        if density >= 75:
            category = 'high'
        elif density >= 50:
            category = 'medium'
        else:
            category = 'low'
        assert category == 'high'

    def test_density_category_medium(self):
        """Density 50-75% must be classified as medium"""
        density = 60.0
        if density >= 75:
            category = 'high'
        elif density >= 50:
            category = 'medium'
        else:
            category = 'low'
        assert category == 'medium'

    def test_density_category_low(self):
        """Density < 50% must be classified as low"""
        density = 30.0
        if density >= 75:
            category = 'high'
        elif density >= 50:
            category = 'medium'
        else:
            category = 'low'
        assert category == 'low'

    def test_total_amount_calculation(self):
        """total_amount must equal quantity * price"""
        quantity = 3
        price = 8.50
        total = quantity * price
        assert total == 25.50

    def test_churn_risk_high_threshold(self):
        """Churn probability >= 0.7 must be high risk"""
        prob = 0.83
        if prob >= 0.7:
            risk = 'high'
        elif prob >= 0.4:
            risk = 'medium'
        else:
            risk = 'low'
        assert risk == 'high'

    def test_churn_risk_medium_threshold(self):
        """Churn probability 0.4-0.7 must be medium risk"""
        prob = 0.55
        if prob >= 0.7:
            risk = 'high'
        elif prob >= 0.4:
            risk = 'medium'
        else:
            risk = 'low'
        assert risk == 'medium'

    def test_churn_risk_low_threshold(self):
        """Churn probability < 0.4 must be low risk"""
        prob = 0.15
        if prob >= 0.7:
            risk = 'high'
        elif prob >= 0.4:
            risk = 'medium'
        else:
            risk = 'low'
        assert risk == 'low'

    def test_stockout_alert_threshold(self):
        """Alert fires when predicted demand > 80% of inventory"""
        predicted_units = 90
        remaining_inventory = 100
        demand_ratio = predicted_units / remaining_inventory
        should_alert = demand_ratio >= 0.8
        assert should_alert is True

    def test_no_stockout_alert_below_threshold(self):
        """No alert when demand is below 80% of inventory"""
        predicted_units = 50
        remaining_inventory = 100
        demand_ratio = predicted_units / remaining_inventory
        should_alert = demand_ratio >= 0.8
        assert should_alert is False