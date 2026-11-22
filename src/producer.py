"""Generateur de commandes (equivalent du producer.py fourni - utilisez le votre s'il est fourni).
  python src/producer.py --mode file  --n 50000          -> data/orders_history.jsonl
  python src/producer.py --mode kafka --rate 20          -> topic Kafka 'orders' (localhost:9094)
~5 % d'evenements en retard (jusqu'a 15 min), ~2 % de doublons (meme order_id et meme status)."""
import argparse, json, random, time
from datetime import datetime, timedelta, timezone

p = argparse.ArgumentParser()
p.add_argument("--mode", choices=["file", "kafka"], required=True)
p.add_argument("--n", type=int, default=50000)
p.add_argument("--rate", type=float, default=20)
p.add_argument("--out", default="data/orders_history.jsonl")
p.add_argument("--restaurants", default="data/restaurants.json")
p.add_argument("--bootstrap", default="localhost:9094")
a = p.parse_args()

random.seed(7)
RESTOS = json.load(open(a.restaurants, encoding="utf-8"))
fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%SZ")
CODE = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN", "Fes": "FES"}


def lifecycle(i, base_time):
    r = random.choice(RESTOS)
    ev = {"order_id": f"ORD-{i:07d}", "restaurant_id": r["restaurant_id"],
          "customer_id": f"C-{random.randint(1, 20000):05d}", "city": r["city"],
          "amount_mad": round(random.uniform(30, 400), 2), "items_count": random.randint(1, 8),
          "distance_km": round(random.uniform(0.5, 9.0), 1),
          "courier_id": f"L-{CODE.get(r['city'], 'XXX')}-{random.randint(1, 15):02d}"}
    final = "CANCELLED" if random.random() < 0.08 else "DELIVERED"
    seq = ["CREATED", "PICKED_UP", final] if final == "DELIVERED" else ["CREATED", final]
    t, out = base_time, []
    for s in seq:
        out.append({**ev, "status": s, "event_time": t})
        t = t + timedelta(minutes=random.randint(3, 20))
    return out


if a.mode == "file":
    start = datetime.now(timezone.utc) - timedelta(days=3)
    n_ev = 0
    with open(a.out, "w", encoding="utf-8") as f:
        for i in range(1, a.n + 1):
            base = start + timedelta(seconds=random.randint(0, 3 * 86400))
            for e in lifecycle(i, base):
                e["event_time"] = fmt(e["event_time"])
                line = json.dumps(e)
                f.write(line + "\n"); n_ev += 1
                if random.random() < 0.02:       # doublon
                    f.write(line + "\n"); n_ev += 1
    print(f"{a.out} : {a.n} commandes, {n_ev} evenements")
else:
    from kafka import KafkaProducer
    prod = KafkaProducer(bootstrap_servers=a.bootstrap, value_serializer=lambda v: json.dumps(v).encode())
    i, pending = 0, []
    while True:
        t0 = time.time()
        if not pending:
            i += 1
            pending = lifecycle(i, datetime.now(timezone.utc))
        e = pending.pop(0)
        late = timedelta(seconds=random.randint(60, 900)) if random.random() < 0.05 else timedelta(0)
        e["event_time"] = fmt(datetime.now(timezone.utc) - late)
        prod.send("orders", e, key=e["order_id"].encode())
        if random.random() < 0.02:
            prod.send("orders", e, key=e["order_id"].encode())            # 2 % doublons
        time.sleep(max(0, 1 / a.rate - (time.time() - t0)))
