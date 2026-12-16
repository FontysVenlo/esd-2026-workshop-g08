"""Per-laptop random data, so no two participants (or an AI) share the same answers."""
from __future__ import annotations

import json
import random
from pathlib import Path

ADJ = ["Velvet", "Static", "Paper", "Lunar", "Golden", "Hollow", "Neon", "Quiet", "Electric", "Wild", "Silver",
       "Crimson", "Glass", "Midnight", "Analog", "Feral", "Solar", "Tidal", "Copper", "Fuzzy"]
NOUN = ["Moths", "Harbour", "Signals", "Orchard", "Parade", "Lanterns", "Machines", "Foxes", "Choir", "Satellites",
        "Rivers", "Arcade", "Tigers", "Ghosts", "Collective", "Radio", "Gardens", "Cassettes", "Wolves", "Engines"]
STAGES = ["Main Meadow", "The Greenhouse", "Neon Tent", "Lakeside", "The Barn"]


def load_or_create(state_dir: Path) -> dict:
    path = state_dir / "seed.json"
    if path.exists():
        data = json.loads(path.read_text())
        data.setdefault("account_limit", 20)
        return data
    rnd = random.Random()
    ids = rnd.sample(range(1000, 10000), 14)
    names = rnd.sample([f"{a} {n}" for a in ADJ for n in NOUN], 14)
    events = []
    for i, (eid, name) in enumerate(zip(ids, names)):
        day = 2 + i % 3
        events.append({
            "id": f"EV-{eid}",
            "artist": name,
            "stage": rnd.choice(STAGES),
            "starts_at": f"2027-07-0{day}T{rnd.randint(14, 23)}:{rnd.choice(['00', '15', '30', '45'])}",
            "price_eur_cents": rnd.randrange(2950, 12950, 50),
        })
    lineup = {
        "festival": "Neon Meadow 2027",
        "currency_rates": {"EUR": 1.0, "USD": round(rnd.uniform(1.04, 1.13), 4), "GBP": round(rnd.uniform(0.82, 0.89), 4)},
        "events": events,
    }
    sections = []
    for letter in "ABCDEFGH":
        rows, per_row = rnd.randint(12, 30), rnd.randint(18, 40)
        sold = rnd.randint(0, rows * per_row)
        sections.append({"section": letter, "rows": rows, "seats_per_row": per_row,
                         "sold": sold, "free": rows * per_row - sold})
    seatmap = {"venue": "Main Meadow grandstand", "sections": sections,
               # padding that makes this a "big" object, like a real seat map with every seat in it
               "seats": [[letter, r, s] for letter in "ABCDEFGH" for r in range(1, 9) for s in range(1, 9)]}
    # concurrency limit differs per laptop, so "how many instances?" has no universal answer
    data = {"lineup": lineup, "seatmap": seatmap, "secret": rnd.randrange(10**8), "account_limit": rnd.randint(12, 24)}
    state_dir.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(data))
    return data
