"""StadiumPulse RAG chat benchmark: analyst questions with hand-written reference SQL.

Split: id % 3 == 0 -> dev (may be used to improve the prompt); everything else -> test (report only).
"""
D = "stadiumdb."
QUESTIONS = [
    (1, "Which stand has the highest total revenue?", f"SELECT stand_id FROM {D}gold_stand_hour GROUP BY stand_id ORDER BY sum(total_revenue) DESC LIMIT 1"),
    (2, "What is the total revenue across all stands?", f"SELECT sum(total_revenue) FROM {D}gold_stand_hour"),
    (3, "Show total revenue for each stand", f"SELECT stand_id, sum(total_revenue) FROM {D}gold_stand_hour GROUP BY stand_id"),
    (4, "How many units did stand D3 sell in total?", f"SELECT sum(total_units_sold) FROM {D}gold_stand_hour WHERE stand_id = 'D3'"),
    (5, "Which item sells the most units?", f"SELECT item FROM {D}pos_transactions GROUP BY item ORDER BY sum(quantity) DESC LIMIT 1"),
    (6, "How many beers were sold?", f"SELECT sum(quantity) FROM {D}pos_transactions WHERE item = 'beer'"),
    (7, "What is the average price of nachos?", f"SELECT avg(price) FROM {D}pos_transactions WHERE item = 'nachos'"),
    (8, "How many transactions were paid with cash?", f"SELECT count() FROM {D}pos_transactions WHERE payment_method = 'cash'"),
    (9, "Revenue by payment method", f"SELECT payment_method, sum(price * quantity) FROM {D}pos_transactions GROUP BY payment_method"),
    (10, "Which gate has the most valid entries?", f"SELECT gate FROM {D}gate_scans WHERE entry_status = 'valid' GROUP BY gate ORDER BY count() DESC LIMIT 1"),
    (11, "How many invalid ticket scans were there?", f"SELECT count() FROM {D}gate_scans WHERE entry_status = 'invalid'"),
    (12, "How many unique fans have attended?", f"SELECT count(DISTINCT fan_id) FROM {D}gate_scans"),
    (13, "How many season ticket holders are there?", f"SELECT count(DISTINCT fan_id) FROM {D}gate_scans WHERE ticket_type = 'season'"),
    (14, "Count the gate scans by ticket type", f"SELECT ticket_type, count() FROM {D}gate_scans GROUP BY ticket_type"),
    (15, "How many fans are at high churn risk?", f"SELECT count() FROM {D}churn_scores WHERE risk_level = 'high'"),
    (16, "Number of fans in each churn risk level", f"SELECT risk_level, count() FROM {D}churn_scores GROUP BY risk_level"),
    (17, "What is the average churn probability?", f"SELECT avg(churn_probability) FROM {D}churn_scores"),
    (18, "List the 10 fans most likely to churn", f"SELECT fan_id FROM {D}churn_scores ORDER BY churn_probability DESC LIMIT 10"),
    (19, "Average churn probability by section zone", f"SELECT section_zone, avg(churn_probability) FROM {D}churn_scores GROUP BY section_zone"),
    (20, "How many high risk fans sit in the upper deck?", f"SELECT count() FROM {D}churn_scores WHERE risk_level = 'high' AND section_zone = 'upper_deck'"),
    (21, "What is the average spend for each churn risk level?", f"SELECT risk_level, avg(avg_spend) FROM {D}churn_scores GROUP BY risk_level"),
    (22, "Which section has the highest average density?", f"SELECT section FROM {D}gold_section_hour GROUP BY section ORDER BY avg(avg_density_pct) DESC LIMIT 1"),
    (23, "Top 5 most crowded sections by average density", f"SELECT section FROM {D}gold_section_hour GROUP BY section ORDER BY avg(avg_density_pct) DESC LIMIT 5"),
    (24, "What is the highest peak density recorded in any section?", f"SELECT max(peak_density_pct) FROM {D}gold_section_hour"),
    (25, "What is the average density of section 136?", f"SELECT avg(avg_density_pct) FROM {D}gold_section_hour WHERE section = 136"),
    (26, "Which stand is forecast to sell the most units in total next game?", f"SELECT stand_id FROM {D}prophet_forecasts GROUP BY stand_id ORDER BY sum(predicted_units) DESC LIMIT 1"),
    (27, "When is stand B2 forecast to hit its peak demand?", f"SELECT forecast_time FROM {D}prophet_forecasts WHERE stand_id = 'B2' ORDER BY predicted_units DESC LIMIT 1"),
    (28, "What are the total forecast units for all stands combined?", f"SELECT sum(predicted_units) FROM {D}prophet_forecasts"),
    (29, "How many transactions happened at stand A1?", f"SELECT count() FROM {D}pos_transactions WHERE stand_id = 'A1'"),
    (30, "What is the average transaction value?", f"SELECT avg(price * quantity) FROM {D}pos_transactions"),
    (31, "Which section buys the most beer?", f"SELECT section FROM {D}pos_transactions WHERE item = 'beer' GROUP BY section ORDER BY sum(quantity) DESC LIMIT 1"),
    (32, "How many distinct fans bought something at a concession stand?", f"SELECT count(DISTINCT fan_id) FROM {D}pos_transactions"),
    (33, "How many fans in the churn table attended 15 or more games?", f"SELECT count() FROM {D}churn_scores WHERE games_attended >= 15"),
    (34, "Show revenue per item", f"SELECT item, sum(price * quantity) FROM {D}pos_transactions GROUP BY item"),
    (35, "Which hour had the most concession units sold overall?", f"SELECT hour_bucket FROM {D}gold_stand_hour GROUP BY hour_bucket ORDER BY sum(total_units_sold) DESC LIMIT 1"),
    (36, "Top 3 stands by units sold", f"SELECT stand_id FROM {D}gold_stand_hour GROUP BY stand_id ORDER BY sum(total_units_sold) DESC LIMIT 3"),
    (37, "How many gate scans came through Gate C?", f"SELECT count() FROM {D}gate_scans WHERE gate = 'Gate C'"),
    (38, "What is the average temperature recorded?", f"SELECT avg(temperature_f) FROM {D}weather_events"),
    (39, "How many rainy weather readings were there?", f"SELECT count() FROM {D}weather_events WHERE condition = 'rainy'"),
    (40, "How many fans have a low churn risk?", f"SELECT count() FROM {D}churn_scores WHERE risk_level = 'low'"),
]
DEV = [q for q in QUESTIONS if q[0] % 3 == 0]
TEST = [q for q in QUESTIONS if q[0] % 3 != 0]
