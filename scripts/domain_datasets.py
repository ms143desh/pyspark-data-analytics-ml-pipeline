"""Synthetic, deterministic multi-industry sample datasets (no real people or companies).

Each generator returns (rows, columns). Every dataset has a realistic signal for its target plus data-quality
problems for the cleaning step: missing values, exact duplicates and some outliers. Each one uses its own seeded RNG,
so adding a dataset never changes the others.
"""

import math
import random
from datetime import date, timedelta


def _rng(seed: int, offset: int) -> random.Random:
    return random.Random(seed * 1000 + offset)


def _sigmoid(x: float) -> float:
    return 1 / (1 + math.exp(-x))


def _dirty(rows: list[dict], rng: random.Random, null_cols: dict[str, float], dup_frac: float) -> list[dict]:
    """Blank out a fraction of values per column, then append exact duplicates and shuffle."""
    for col, frac in null_cols.items():
        for row in rng.sample(rows, k=int(len(rows) * frac)):
            row[col] = None
    rows += [dict(r) for r in rng.sample(rows, k=int(len(rows) * dup_frac))]
    rng.shuffle(rows)
    return rows


# ---- Retail / e-commerce (regression: revenue)
def retail_sales(n: int = 4000, seed: int = 42):
    rng = _rng(seed, 1)
    categories = {"electronics": 320.0, "home": 85.0, "fashion": 45.0, "grocery": 12.0, "beauty": 25.0, "sports": 60.0}
    regions = ["north", "south", "east", "west", "central"]
    rows = []
    for i in range(n):
        cat = rng.choice(list(categories))
        channel = rng.choices(["online", "store", "marketplace"], weights=[50, 35, 15])[0]
        day = date(2025, 1, 1) + timedelta(days=rng.randint(0, 364))
        unit_price = round(categories[cat] * rng.lognormvariate(0, 0.35), 2)
        promo = rng.random() < 0.25
        discount = round(rng.uniform(0.1, 0.4), 2) if promo else 0.0
        seasonal = 1.6 if day.month in (11, 12) else 1.0
        quantity = max(1, int(rng.expovariate(1 / (2.2 * seasonal * (1.5 if promo else 1.0)))) + 1)
        revenue = round(unit_price * quantity * (1 - discount) * (0.97 if channel == "marketplace" else 1.0), 2)
        rows.append(
            {
                "order_id": f"ORD-{100000 + i}",
                "order_date": day.isoformat(),
                "region": rng.choice(regions),
                "channel": channel,
                "category": cat,
                "unit_price": unit_price,
                "quantity": quantity,
                "discount_pct": discount,
                "is_promo": int(promo),
                "customer_age": rng.randint(18, 75),
                "loyalty_member": rng.choice(["yes", "no"]),
                "revenue": revenue,
            }
        )
    for row in rng.sample(rows, k=n // 200):  # outliers: bulk B2B orders
        row["quantity"] *= 8
        row["revenue"] = round(row["revenue"] * 8, 2)
    rows = _dirty(rows, rng, {"customer_age": 0.04, "loyalty_member": 0.03, "region": 0.01}, 0.02)
    return rows, list(rows[0].keys())


# ---- Healthcare (binary classification: readmitted)
def hospital_readmissions(n: int = 3000, seed: int = 42):
    rng = _rng(seed, 2)
    rows = []
    for i in range(n):
        age = int(min(95, max(18, rng.gauss(62, 15))))
        admission = rng.choices(["emergency", "urgent", "elective"], weights=[50, 30, 20])[0]
        los = max(1, int(rng.lognormvariate(1.3, 0.6)))
        procedures = rng.randint(0, 6)
        meds = max(1, int(rng.gauss(14 + los, 6)))
        diagnoses = rng.randint(1, 12)
        prior = min(10, int(rng.expovariate(1 / 1.2)))
        hba1c = rng.choices(["normal", ">7", ">8", "not_tested"], weights=[30, 15, 15, 40])[0]
        score = (
            0.025 * (age - 60)
            + 0.09 * los
            + 0.35 * prior
            + 0.05 * diagnoses
            + (0.5 if admission == "emergency" else 0)
            + (0.4 if hba1c == ">8" else 0)
            - 2.2
        )
        rows.append(
            {
                "patient_id": f"P{20000 + i}",
                "age": age,
                "gender": rng.choice(["female", "male"]),
                "admission_type": admission,
                "length_of_stay_days": los,
                "num_procedures": procedures,
                "num_medications": meds,
                "num_diagnoses": diagnoses,
                "prior_visits": prior,
                "hba1c_result": hba1c,
                "discharge_to": rng.choices(["home", "home_care", "rehab", "nursing"], weights=[60, 20, 12, 8])[0],
                "readmitted": "yes" if rng.random() < _sigmoid(score) else "no",
            }
        )
    rows = _dirty(rows, rng, {"hba1c_result": 0.05, "num_medications": 0.03, "discharge_to": 0.02}, 0.015)
    return rows, list(rows[0].keys())


# ---- Finance / credit risk (binary: defaulted)
def loan_applications(n: int = 4000, seed: int = 42):
    rng = _rng(seed, 3)
    purposes = ["debt_consolidation", "home_improvement", "car", "business", "education", "medical"]
    rows = []
    for i in range(n):
        income = round(max(12000, rng.lognormvariate(10.9, 0.45)), -2)
        credit = int(min(850, max(300, rng.gauss(680, 70))))
        amount = round(min(income * 0.8, max(1000, rng.lognormvariate(9.4, 0.7))), -2)
        term = rng.choice([36, 60])
        rate = round(max(4.0, 32 - credit / 30 + (2 if term == 60 else 0) + rng.gauss(0, 1.5)), 2)
        dti = round(min(60, max(0, rng.gauss(18, 8))), 1)
        emp = min(40, int(rng.expovariate(1 / 6)))
        purpose = rng.choice(purposes)
        score = (
            -0.012 * (credit - 680)
            + 0.06 * (dti - 18)
            + 0.08 * (rate - 12)
            - 0.03 * emp
            + (0.4 if purpose in ("business", "medical") else 0)
            + 0.25 * math.log(amount / 10000 + 1)
            - 2.0
        )
        rows.append(
            {
                "loan_id": f"L{300000 + i}",
                "loan_amount": amount,
                "term_months": term,
                "interest_rate": rate,
                "annual_income": income,
                "debt_to_income": dti,
                "credit_score": credit,
                "employment_years": emp,
                "home_ownership": rng.choices(["rent", "mortgage", "own"], weights=[45, 40, 15])[0],
                "purpose": purpose,
                "state": rng.choice(["CA", "TX", "NY", "FL", "IL", "WA", "GA", "NC"]),
                "defaulted": int(rng.random() < _sigmoid(score)),
            }
        )
    for row in rng.sample(rows, k=n // 250):  # data-entry errors: impossible incomes
        row["annual_income"] = -abs(row["annual_income"])
    rows = _dirty(rows, rng, {"employment_years": 0.05, "debt_to_income": 0.02, "home_ownership": 0.02}, 0.01)
    return rows, list(rows[0].keys())


# ---- Real estate (regression: price)
def house_prices(n: int = 2500, seed: int = 42):
    rng = _rng(seed, 4)
    cities = {"Springfield": 2100, "Riverton": 3400, "Lakeside": 4800, "Hillview": 2700, "Bayport": 6200}
    rows = []
    for i in range(n):
        city = rng.choice(list(cities))
        ptype = rng.choices(["house", "apartment", "townhouse"], weights=[50, 35, 15])[0]
        sqft = int(max(350, rng.gauss({"house": 1900, "apartment": 850, "townhouse": 1400}[ptype], 350)))
        beds = max(1, min(7, round(sqft / 550 + rng.gauss(0, 0.6))))
        baths = max(1, min(5, round(beds * 0.7 + rng.gauss(0, 0.4))))
        year = rng.randint(1925, 2024)
        dist = round(max(0.3, rng.expovariate(1 / 9)), 1)
        garage = int(ptype != "apartment" and rng.random() < 0.75)
        condition = rng.choices(["poor", "fair", "good", "excellent"], weights=[8, 27, 45, 20])[0]
        price = (
            cities[city]
            * sqft
            * (1 - min(0.45, dist * 0.012))
            * (1 + (year - 1975) * 0.002)
            * {"poor": 0.8, "fair": 0.92, "good": 1.0, "excellent": 1.15}[condition]
            + garage * 18000
            + baths * 9000
        ) * rng.lognormvariate(0, 0.08)
        rows.append(
            {
                "listing_id": f"H{5000 + i}",
                "city": city,
                "property_type": ptype,
                "sqft": sqft,
                "bedrooms": beds,
                "bathrooms": baths,
                "year_built": year,
                "lot_size_sqft": int(sqft * rng.uniform(1.2, 4.0)) if ptype == "house" else None,
                "garage": garage,
                "condition": condition,
                "distance_to_center_km": dist,
                "price": round(price, -2),
            }
        )
    rows = _dirty(rows, rng, {"year_built": 0.03, "condition": 0.02, "bathrooms": 0.01}, 0.02)
    return rows, list(rows[0].keys())


# ---- Energy / utilities (regression: energy_kwh) -> JSON lines
def energy_consumption(n: int = 5000, seed: int = 42):
    rng = _rng(seed, 5)
    base = {"office": 0.11, "retail": 0.14, "residential": 0.05, "warehouse": 0.03, "hospital": 0.22}
    rows = []
    for i in range(n):
        btype = rng.choice(list(base))
        area = int(max(80, rng.lognormvariate(7.2 if btype != "residential" else 5.0, 0.5)))
        hour = rng.randint(0, 23)
        weekend = int(rng.random() < 2 / 7)
        temp = round(rng.gauss(14, 9), 1)
        occupancy = (
            1.0 if btype == "hospital" else (0.35 if weekend and btype == "office" else 1.0 if 8 <= hour <= 18 else 0.4)
        )
        hvac = rng.choice(["heat_pump", "gas_boiler", "central_ac", "district"])
        hvac_load = abs(temp - 19) * (0.006 if hvac == "heat_pump" else 0.009)
        kwh = area * (base[btype] * occupancy + hvac_load) * rng.lognormvariate(0, 0.1)
        rows.append(
            {
                "meter_id": f"M{i % 400:04d}",
                "building_type": btype,
                "region": rng.choice(["coastal", "inland", "mountain", "urban"]),
                "floor_area_m2": area,
                "occupants": max(1, int(area / rng.uniform(15, 40))),
                "hour": hour,
                "is_weekend": weekend,
                "outdoor_temp_c": temp,
                "humidity_pct": round(min(100, max(10, rng.gauss(60, 15))), 1),
                "hvac_type": hvac,
                "solar_panels": rng.choice(["yes", "no"]),
                "energy_kwh": round(kwh, 2),
            }
        )
    for row in rng.sample(rows, k=n // 300):  # meter glitches
        row["energy_kwh"] = 0.0
    rows = _dirty(rows, rng, {"outdoor_temp_c": 0.03, "humidity_pct": 0.04, "solar_panels": 0.02}, 0.01)
    return rows, list(rows[0].keys())


# ---- Manufacturing / IoT (binary 0/1: machine_failure) -> Parquet
def machine_sensors(n: int = 5000, seed: int = 42):
    rng = _rng(seed, 6)
    rows = []
    for i in range(n):
        mtype = rng.choices(["L", "M", "H"], weights=[60, 30, 10])[0]
        air = round(rng.gauss(300, 2), 1)
        process = round(air + 10 + rng.gauss(0, 1), 1)
        rpm = int(max(1150, rng.gauss(1540, 180)))
        torque = round(max(3, rng.gauss(40, 10)), 1)
        wear = rng.randint(0, 250)
        vibration = round(max(0.2, rng.gauss(2.5 + wear / 120, 0.6)), 2)
        power = torque * rpm * 2 * math.pi / 60
        score = (
            0.025 * (wear - 180)
            + 0.9 * max(0, vibration - 4.0)
            + 0.0004 * abs(power - 6500)
            + 0.6 * max(0, (process - air) < 8.6)
            + {"L": 0.3, "M": 0.0, "H": -0.3}[mtype]
            - 3.4
        )
        rows.append(
            {
                "reading_id": i + 1,
                "machine_type": mtype,
                "line": rng.choice(["A", "B", "C", "D"]),
                "air_temp_k": air,
                "process_temp_k": process,
                "rotational_speed_rpm": rpm,
                "torque_nm": torque,
                "tool_wear_min": wear,
                "vibration_mm_s": vibration,
                "shift": rng.choice(["day", "evening", "night"]),
                "machine_failure": int(rng.random() < _sigmoid(score)),
            }
        )
    rows = _dirty(rows, rng, {"vibration_mm_s": 0.03, "torque_nm": 0.02}, 0.01)
    return rows, list(rows[0].keys())


# ---- HR / people analytics (binary: attrition)
def employee_attrition(n: int = 2000, seed: int = 42):
    rng = _rng(seed, 7)
    depts = {"engineering": 7800, "sales": 5600, "support": 4200, "finance": 6900, "hr": 5100, "operations": 4800}
    rows = []
    for i in range(n):
        dept = rng.choice(list(depts))
        level = rng.choices([1, 2, 3, 4, 5], weights=[30, 30, 20, 13, 7])[0]
        years = min(35, int(rng.expovariate(1 / 5)))
        income = round(depts[dept] * (1 + 0.35 * (level - 1)) * rng.lognormvariate(0, 0.12), -1)
        overtime = rng.random() < (0.45 if dept in ("sales", "support") else 0.25)
        satisfaction = rng.randint(1, 4)
        distance = int(rng.expovariate(1 / 9)) + 1
        score = (
            1.1 * overtime
            - 0.55 * (satisfaction - 2.5)
            - 0.08 * years
            - 0.00012 * (income - 6000)
            + 0.03 * distance
            - 0.25 * (level - 1)
            - 1.3
        )
        rows.append(
            {
                "employee_id": f"E{1000 + i}",
                "age": min(65, 21 + years + rng.randint(0, 18)),
                "department": dept,
                "job_level": level,
                "monthly_income": income,
                "years_at_company": years,
                "overtime": "yes" if overtime else "no",
                "job_satisfaction": satisfaction,
                "work_life_balance": rng.randint(1, 4),
                "distance_from_home_km": distance,
                "remote_days_per_week": rng.choice([0, 0, 1, 2, 3, 5]),
                "attrition": "yes" if rng.random() < _sigmoid(score) else "no",
            }
        )
    rows = _dirty(rows, rng, {"work_life_balance": 0.04, "monthly_income": 0.02}, 0.015)
    return rows, list(rows[0].keys())


# ---- Agriculture (regression: yield_t_ha) -> JSON array
def crop_yield(n: int = 1800, seed: int = 42):
    rng = _rng(seed, 8)
    crops = {"wheat": 3.4, "maize": 5.8, "rice": 4.6, "soybean": 2.7, "barley": 3.1}
    rows = []
    for i in range(n):
        crop = rng.choice(list(crops))
        rain = round(max(150, rng.gauss(650, 180)), 1)
        temp = round(rng.gauss(19, 4), 1)
        fert = round(max(0, rng.gauss(120, 45)), 1)
        irrigated = rng.random() < 0.4
        ph = round(min(8.5, max(4.5, rng.gauss(6.5, 0.6))), 2)
        water = min(1.15, (rain + (300 if irrigated else 0)) / 750)
        yield_t = (
            crops[crop]
            * water
            * (1 - abs(temp - 20) * 0.025)
            * (0.75 + min(fert, 220) / 600)
            * (1 - abs(ph - 6.5) * 0.08)
            * rng.lognormvariate(0, 0.07)
        )
        rows.append(
            {
                "field_id": f"F{700 + i}",
                "region": rng.choice(["plains", "valley", "highlands", "delta"]),
                "crop": crop,
                "season_year": rng.randint(2018, 2025),
                "rainfall_mm": rain,
                "avg_temp_c": temp,
                "fertilizer_kg_ha": fert,
                "pesticide_kg_ha": round(max(0, rng.gauss(2.0, 0.8)), 2),
                "soil_ph": ph,
                "irrigated": "yes" if irrigated else "no",
                "yield_t_ha": round(yield_t, 3),
            }
        )
    rows = _dirty(rows, rng, {"pesticide_kg_ha": 0.04, "soil_ph": 0.02}, 0.015)
    return rows, list(rows[0].keys())


# file name -> (generator, format)
DATASETS = {
    "retail_sales.csv": (retail_sales, "csv"),
    "hospital_readmissions.csv": (hospital_readmissions, "csv"),
    "loan_applications.csv": (loan_applications, "csv"),
    "house_prices.csv": (house_prices, "csv"),
    "employee_attrition.csv": (employee_attrition, "csv"),
    "energy_consumption.json": (energy_consumption, "jsonl"),
    "crop_yield.json": (crop_yield, "json-array"),
    "machine_sensors.parquet": (machine_sensors, "parquet"),
}
