"""Genere data/restaurants.json (200 lignes) si le fichier officiel n'est pas disponible."""
import json, random
random.seed(42)
CITIES = {"Casablanca": (33.57, -7.59), "Rabat": (34.02, -6.84), "Marrakech": (31.63, -8.00),
          "Tanger": (35.77, -5.80), "Fes": (34.03, -5.00)}
CATS = ["pizza", "tacos", "sushi", "marocain", "burger", "healthy"]
rows = []
for i in range(1, 201):
    city = random.choice(list(CITIES))
    lat, lon = CITIES[city]
    rows.append({"restaurant_id": f"R-{i:03d}", "name": f"Resto {i}", "city": city,
                 "category": random.choice(CATS),
                 "latitude": round(lat + random.uniform(-0.05, 0.05), 5),
                 "longitude": round(lon + random.uniform(-0.05, 0.05), 5)})
with open("data/restaurants.json", "w", encoding="utf-8") as f:
    json.dump(rows, f, ensure_ascii=False, indent=1)
print(len(rows), "restaurants ecrits dans data/restaurants.json")
