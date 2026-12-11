"""Generative model of a stadium season, shared by the history generator and the live simulator.

The original simulator drew every field at random (a new random fan_id on every event), so there was
no behaviour for the ML models to learn. This module gives the data real, documented structure:

Fans (fixed population, ids 1000-9999)
  - ticket_type (season / single / group) and a latent loyalty in [0, 1] (season holders are more loyal)
  - a home section; lower-bowl centre sections are more popular, so some sections run hot
  - spend_level (lognormal) and beer_affinity
Attendance (per game)
  p(attend) rises with loyalty and season tickets and with recent team form; it falls in the rain
Churn (permanent drop-out after a game, the thing the churn model must detect)
  hazard rises with low loyalty, sitting in an overcrowded section (>85% density), home losses
  (for low-loyalty fans) and each missed game; season holders churn at half the rate
Concession demand (per 10-minute bucket)
  pre-game rush, a halftime spike, a quiet Q4; beer and soda rise with temperature;
  beer rises when the home team is losing by more than 5 points
Nothing in the data is a deterministic function of a model feature: labels come from future
behaviour, and every relationship has noise.
"""
import math
import random
import uuid
from collections import defaultdict
from datetime import datetime, timedelta

SEED = 20260901
STANDS = ["A1", "B2", "C1", "D3", "E2"]
GATES = ["Gate A", "Gate B", "Gate C", "Gate D"]
SECTIONS = list(range(101, 149))
SECTION_CAPACITY = 200
MENU = {"beer": 11.50, "hot dog": 7.00, "nachos": 9.00, "soda": 5.00, "pretzel": 6.50}
PAYMENT = ["card", "card", "app", "cash"]
FAN_IDS = range(1000, 10000)

# minutes relative to tip-off
PHASES = [(-60, 0, "pregame"), (0, 36, "q1"), (36, 72, "q2"), (72, 92, "halftime"),
          (92, 128, "q3"), (128, 164, "q4")]
PHASE_DEMAND = {"pregame": 1.6, "q1": 0.7, "q2": 0.8, "halftime": 3.2, "q3": 0.7, "q4": 0.4}
PHASE_PRESENCE = {"pregame": 0.55, "q1": 0.95, "q2": 1.0, "halftime": 0.9, "q3": 0.97, "q4": 0.8}

N_GAMES = 30
SEASON_START = datetime(2026, 8, 27, 19, 30)   # game 30 lands on 2026-12-07


def phase_of(minute):
    for lo, hi, name in PHASES:
        if lo <= minute < hi:
            return name
    return "postgame"


def stand_for_section(section):
    return STANDS[min(4, (section - 101) * 5 // 48)]


def gate_for_section(section):
    return GATES[min(3, (section - 101) * 4 // 48)]


def sigmoid(x):
    return 1 / (1 + math.exp(-x))


class Fan:
    __slots__ = ("fan_id", "ticket_type", "loyalty", "home_section", "spend_level", "beer_affinity",
                 "churned_after", "missed_streak")

    def __init__(self, fan_id, rng):
        self.fan_id = fan_id
        r = rng.random()
        self.ticket_type = "season" if r < 0.25 else ("group" if r < 0.40 else "single")
        a, b = {"season": (6, 2), "single": (2.2, 2.8), "group": (2, 3.5)}[self.ticket_type]
        self.loyalty = rng.betavariate(a, b)
        # centre lower-bowl sections (around 110-114 and 134-138) are the most wanted seats
        while True:
            s = rng.choice(SECTIONS)
            pref = 1.0 + 1.4 * math.exp(-((s - 112) ** 2) / 18) + 1.2 * math.exp(-((s - 136) ** 2) / 18)
            if rng.random() < pref / 2.4:
                self.home_section = s
                break
        self.spend_level = rng.lognormvariate(0, 0.35)
        self.beer_affinity = rng.betavariate(2, 2)
        self.churned_after = None   # game number after which the fan stopped coming
        self.missed_streak = 0

    @property
    def zone(self):
        return "lower_bowl" if self.home_section <= 120 else "upper_deck"


def make_fans(rng):
    return [Fan(i, rng) for i in FAN_IDS]


class Game:
    def __init__(self, number, start, rng, form):
        self.number = number
        self.start = start
        season_frac = (number - 1) / max(1, N_GAMES - 1)
        self.temperature = round(84 - 38 * season_frac + rng.gauss(0, 5), 1)
        self.rain = rng.random() < 0.18
        self.condition = "rainy" if self.rain else rng.choice(["clear", "clear", "cloudy", "windy"])
        self.humidity = round(min(95, max(20, rng.gauss(70 if self.rain else 50, 12))), 1)
        self.wind = round(abs(rng.gauss(8, 5)), 1)
        self.form = form                      # home team's recent win rate (0..1), drives attendance
        strength = rng.gauss(0.6, 2.2)        # per-game edge in points per quarter
        # minute-by-minute score differential (home - away)
        self.score_diff = {}
        diff = 0.0
        for m in range(0, 164):
            if phase_of(m) != "halftime":
                diff += rng.gauss(strength / 36, 1.15)
            self.score_diff[m] = round(diff)
        final = self.score_diff[163]
        self.home_win = final > 0 or (final == 0 and rng.random() < 0.5)

    def diff_at(self, minute):
        if minute < 0:
            return 0
        return self.score_diff.get(min(minute, 163), 0)


def attend_probability(fan, game):
    x = -1.6 + 3.4 * fan.loyalty + (0.9 if fan.ticket_type == "season" else 0) + 1.0 * (game.form - 0.5)
    if game.rain:
        x -= 0.5
    return sigmoid(x)


def churn_hazard(fan, attended, section_density, home_win):
    h = 0.002 + 0.040 * (1 - fan.loyalty) ** 3
    if attended and section_density > 85:
        h += 0.022                            # overcrowded section, bad experience
    if attended and not home_win:
        h += 0.012 * (1 - fan.loyalty)
    h += 0.006 * min(fan.missed_streak, 4)    # disengagement
    if fan.ticket_type == "season":
        h *= 0.5
    return min(h, 0.5)


def purchase_minutes(rng, n):
    """Draw n purchase times (minutes from tip-off) following the phase demand curve."""
    weights = [(lo, hi, PHASE_DEMAND[name] * (hi - lo)) for lo, hi, name in PHASES]
    total = sum(w for _, _, w in weights)
    out = []
    for _ in range(n):
        r = rng.random() * total
        for lo, hi, w in weights:
            if r < w:
                out.append(rng.uniform(lo, hi))
                break
            r -= w
    return out


def choose_item(rng, fan, game, minute):
    heat = (game.temperature - 65) / 20
    losing = game.diff_at(int(minute)) < -5
    w = {
        "beer": max(0.05, 0.30 * (0.6 + fan.beer_affinity) * (1 + 0.45 * heat) * (1.35 if losing else 1.0)),
        "soda": max(0.05, 0.18 * (1 + 0.35 * heat)),
        "hot dog": 0.20 * (1 + (0.4 if phase_of(minute) == "halftime" else 0)),
        "nachos": 0.16,
        "pretzel": 0.14 * (1 - 0.2 * heat),
    }
    r = rng.random() * sum(w.values())
    for item, wt in w.items():
        if r < wt:
            return item
        r -= wt
    return "soda"


def n_purchases(rng, fan, game):
    lam = 1.25 * fan.spend_level * (1 + 0.10 * (game.temperature - 65) / 20)
    # Poisson via inversion (stdlib only)
    L, k, p = math.exp(-lam), 0, 1.0
    while True:
        p *= rng.random()
        if p <= L:
            return k
        k += 1


def price_of(item, rng):
    return round(MENU[item] * rng.uniform(0.97, 1.05), 2)


def game_start(number):
    d = SEASON_START + timedelta(days=int(round((number - 1) * 3.5)))
    return d.replace(hour=19, minute=30, second=0, microsecond=0)


def ev(ts):
    return {"event_id": str(uuid.uuid4()), "timestamp": ts, "processing_time": ts, "is_duplicate": 0, "is_late_arrival": 0}


class _Discard(list):
    def append(self, _):   # the row is still built (same rng calls, same season), just not kept
        pass


def simulate(rng, keep_events=True):
    """Simulate the season. Returns (events by table, games rows, game_context rows, fans, home results).
    keep_events=False replays the identical season cheaply (used by the live simulator to get fan state)."""
    fans = make_fans(rng)
    results = []
    buf = defaultdict(list if keep_events else _Discard)
    games_rows, ctx_rows = [], []
    for g in range(1, N_GAMES + 1):
        form = sum(results[-5:]) / len(results[-5:]) if results else 0.5
        game = Game(g, game_start(g), rng, form)
        tip = game.start
        active = [f for f in fans if f.churned_after is None]
        attending = [f for f in active if rng.random() < attend_probability(f, game)]
        attending_ids = {f.fan_id for f in attending}
        by_section = defaultdict(int)
        for f in attending:
            by_section[f.home_section] += 1
        peak_density = {s: min(100.0, 100 * by_section[s] / SECTION_CAPACITY) for s in SECTIONS}

        for f in attending:  # gate scans
            t = tip + timedelta(minutes=rng.triangular(-75, 20, -25))
            buf["gate_scans"].append({**ev(t), "event_type": "gate_scan", "fan_id": f.fan_id,
                                      "gate": gate_for_section(f.home_section), "section_assigned": f.home_section,
                                      "ticket_type": f.ticket_type,
                                      "entry_status": "valid" if rng.random() < 0.97 else "invalid"})
            for m in purchase_minutes(rng, n_purchases(rng, f, game)):  # concessions
                item = choose_item(rng, f, game, m)
                stand = stand_for_section(f.home_section) if rng.random() < 0.8 else rng.choice(STANDS)
                qty = 1 + (rng.random() < (0.45 if item == "beer" else 0.2)) + (rng.random() < 0.08)
                buf["pos_transactions"].append({**ev(tip + timedelta(minutes=m)), "event_type": "pos_transaction",
                                                "fan_id": f.fan_id, "section": f.home_section, "stand_id": stand,
                                                "item": item, "quantity": qty, "price": price_of(item, rng),
                                                "payment_method": rng.choice(PAYMENT)})
        for m in range(-60, 164, 10):  # 10-minute context, occupancy and weather
            t = tip + timedelta(minutes=m)
            phase = phase_of(m)
            ctx_rows.append({"game_id": g, "bucket": t, "minute": m, "phase": phase,
                             "score_diff": game.diff_at(m), "temperature_f": game.temperature})
            for s in SECTIONS:
                count = round(by_section[s] * PHASE_PRESENCE[phase] * rng.uniform(0.95, 1.02))
                count = min(count, SECTION_CAPACITY)
                buf["section_occupancy"].append({**ev(t), "event_type": "section_occupancy", "section": s,
                                                 "capacity": SECTION_CAPACITY, "current_count": count,
                                                 "density_pct": round(100 * count / SECTION_CAPACITY, 1)})
            buf["weather_events"].append({**ev(t), "event_type": "weather",
                                          "temperature_f": round(game.temperature + rng.gauss(0, 0.8), 1),
                                          "humidity_pct": game.humidity, "condition": game.condition,
                                          "wind_mph": game.wind})
        buf["city_events"].append({**ev(tip - timedelta(hours=2)), "event_type": "city_event",
                                   "event_name": rng.choice(["No competing event"] * 3 + ["Concert at MSG", "Yankees Game", "Broadway Show"]),
                                   "distance_miles": round(rng.uniform(0.5, 10), 1),
                                   "expected_attendance": rng.randint(1000, 50000)})
        games_rows.append({"game_id": g, "start_time": tip, "temperature_f": game.temperature,
                           "condition": game.condition, "home_win": int(game.home_win),
                           "final_score_diff": game.score_diff[163], "attendance": len(attending)})
        results.append(int(game.home_win))
        for f in active:  # churn after the game
            att = f.fan_id in attending_ids
            f.missed_streak = 0 if att else f.missed_streak + 1
            if rng.random() < churn_hazard(f, att, peak_density[f.home_section], game.home_win):
                f.churned_after = g
        if keep_events:
            print(f"  game {g:2d} {tip:%Y-%m-%d} {game.temperature:5.1f}F {game.condition:6s} "
                  f"{'W' if game.home_win else 'L'} {game.score_diff[163]:+3d}  attendance {len(attending):5d}  "
                  f"active fans {sum(f.churned_after is None for f in fans)}")
    return buf, games_rows, ctx_rows, fans, results
