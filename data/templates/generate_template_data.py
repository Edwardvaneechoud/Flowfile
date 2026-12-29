"""Generate template CSV data files for Flowfile flow templates.

Run this script once to generate all CSV files, then commit them to the repo.
Uses random.seed(42) for reproducible output.

Usage:
    python generate_template_data.py
"""

import csv
import math
import random
from datetime import datetime, timedelta
from pathlib import Path

random.seed(42)

OUTPUT_DIR = Path(__file__).parent


def write_csv(filename: str, headers: list[str], rows: list[list]) -> None:
    path = OUTPUT_DIR / filename
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(rows)
    print(f"  Written {len(rows)} rows to {filename}")


def random_date(start: datetime, end: datetime) -> str:
    delta = end - start
    random_days = random.randint(0, delta.days)
    return (start + timedelta(days=random_days)).strftime("%Y-%m-%d")


def generate_sales_data():
    """~1000 sales records for filtering, aggregation, sorting."""
    products = ["Laptop", "Phone", "Tablet", "Monitor", "Keyboard", "Mouse", "Headphones", "Webcam"]
    categories = {"Laptop": "Computers", "Phone": "Mobile", "Tablet": "Mobile", "Monitor": "Computers",
                  "Keyboard": "Accessories", "Mouse": "Accessories", "Headphones": "Audio", "Webcam": "Accessories"}
    regions = ["North", "South", "East", "West"]
    start = datetime(2023, 1, 1)
    end = datetime(2024, 12, 31)

    rows = []
    for i in range(1, 1001):
        product = random.choice(products)
        rows.append([
            i,
            product,
            categories[product],
            random.choice(regions),
            round(random.uniform(25, 2500), 2),
            random_date(start, end),
        ])
    write_csv("sales_data.csv", ["order_id", "product", "category", "region", "amount", "date"], rows)


def generate_customers():
    """~500 customers with intentional duplicates for deduplication demo."""
    first_names = ["James", "Mary", "John", "Patricia", "Robert", "Jennifer", "Michael", "Linda",
                   "William", "Elizabeth", "David", "Barbara", "Richard", "Susan", "Joseph", "Jessica",
                   "Thomas", "Sarah", "Charles", "Karen", "Emma", "Oliver", "Sophia", "Liam"]
    last_names = ["Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia", "Miller", "Davis",
                  "Rodriguez", "Martinez", "Wilson", "Anderson", "Taylor", "Thomas", "Moore", "Jackson"]
    cities = ["New York", "Los Angeles", "Chicago", "Houston", "Phoenix", "Philadelphia",
              "San Antonio", "San Diego", "Dallas", "Austin", "Seattle", "Denver", "Boston"]
    segments = ["Premium", "Standard", "Basic"]
    start = datetime(2020, 1, 1)
    end = datetime(2024, 6, 30)

    rows = []
    emails_used = []
    for i in range(1, 451):
        first = random.choice(first_names)
        last = random.choice(last_names)
        email = f"{first.lower()}.{last.lower()}{random.randint(1, 99)}@example.com"
        emails_used.append((first, last, email))
        rows.append([
            f"C{i:04d}",
            f"{first} {last}",
            email,
            random.choice(cities),
            random.choice(segments),
            random_date(start, end),
        ])

    # Add ~50 intentional duplicates (same email, possibly slightly different data)
    for _ in range(50):
        orig = random.choice(emails_used)
        rows.append([
            f"C{len(rows) + 1:04d}",
            f"{orig[0]} {orig[1]}",
            orig[2],  # same email = duplicate
            random.choice(cities),
            random.choice(segments),
            random_date(start, end),
        ])
    random.shuffle(rows)
    write_csv("customers.csv", ["customer_id", "name", "email", "city", "segment", "signup_date"], rows)


def generate_employees():
    """~200 employees for formula, filter, sort demo."""
    first_names = ["Alice", "Bob", "Carol", "Dan", "Eve", "Frank", "Grace", "Hank",
                   "Iris", "Jack", "Kate", "Leo", "Mia", "Noah", "Olivia", "Pete",
                   "Quinn", "Rosa", "Sam", "Tina", "Uma", "Vic", "Wendy", "Xander"]
    last_names = ["Adams", "Baker", "Clark", "Dixon", "Ellis", "Fisher", "Grant", "Hayes",
                  "Irwin", "Jensen", "Klein", "Lopez", "Morgan", "Nash", "Owen", "Park"]
    departments = ["Engineering", "Marketing", "Sales", "HR", "Finance", "Operations", "Legal", "Support"]
    statuses = ["Active", "Active", "Active", "Active", "Inactive"]  # 80% active

    rows = []
    for i in range(1, 201):
        rows.append([
            i,
            random.choice(first_names),
            random.choice(last_names),
            random.choice(departments),
            random.choice(statuses),
            round(random.uniform(45000, 150000), 2),
        ])
    write_csv("employees.csv", ["emp_id", "first_name", "last_name", "department", "status", "salary"], rows)


def generate_products():
    """~50 products for join enrichment."""
    product_data = [
        ("Laptop Pro 15", "Computers", 1299.99), ("Laptop Air 13", "Computers", 999.99),
        ("Desktop Tower", "Computers", 1599.99), ("Mini PC", "Computers", 499.99),
        ("Phone X", "Mobile", 899.99), ("Phone SE", "Mobile", 429.99),
        ("Phone Plus", "Mobile", 1099.99), ("Tablet 10", "Mobile", 599.99),
        ("Tablet Mini", "Mobile", 399.99), ("Tablet Pro", "Mobile", 799.99),
        ("Monitor 27", "Displays", 449.99), ("Monitor 32", "Displays", 599.99),
        ("Monitor Ultra", "Displays", 899.99), ("Portable Monitor", "Displays", 299.99),
        ("Mechanical Keyboard", "Accessories", 129.99), ("Wireless Keyboard", "Accessories", 79.99),
        ("Gaming Mouse", "Accessories", 69.99), ("Ergonomic Mouse", "Accessories", 89.99),
        ("Wireless Mouse", "Accessories", 49.99), ("USB Hub", "Accessories", 39.99),
        ("Webcam HD", "Accessories", 79.99), ("Webcam 4K", "Accessories", 149.99),
        ("Headphones Pro", "Audio", 299.99), ("Headphones Basic", "Audio", 79.99),
        ("Earbuds Pro", "Audio", 199.99), ("Earbuds Basic", "Audio", 49.99),
        ("Speaker Portable", "Audio", 129.99), ("Speaker Desktop", "Audio", 89.99),
        ("Microphone USB", "Audio", 119.99), ("Microphone Pro", "Audio", 249.99),
        ("Mouse Pad XL", "Accessories", 29.99), ("Laptop Stand", "Accessories", 59.99),
        ("Cable USB-C", "Accessories", 14.99), ("Charger Fast", "Accessories", 34.99),
        ("Power Bank", "Accessories", 49.99), ("Screen Protector", "Accessories", 19.99),
        ("Phone Case", "Accessories", 24.99), ("Tablet Case", "Accessories", 34.99),
        ("Docking Station", "Accessories", 179.99), ("External SSD 1TB", "Storage", 109.99),
        ("External SSD 2TB", "Storage", 179.99), ("Flash Drive 128GB", "Storage", 19.99),
        ("SD Card 256GB", "Storage", 39.99), ("NAS Drive", "Storage", 299.99),
        ("Router WiFi 6", "Networking", 149.99), ("Network Switch", "Networking", 49.99),
        ("Ethernet Cable", "Networking", 9.99), ("WiFi Adapter", "Networking", 29.99),
        ("Printer Laser", "Office", 249.99), ("Printer Inkjet", "Office", 129.99),
    ]
    rows = []
    for i, (name, category, price) in enumerate(product_data, 1):
        rows.append([i, name, category, price])
    write_csv("products.csv", ["product_id", "name", "category", "unit_price"], rows)


def generate_orders():
    """~1000 orders referencing products and customers for join enrichment."""
    start = datetime(2023, 1, 1)
    end = datetime(2024, 12, 31)

    rows = []
    for i in range(1, 1001):
        rows.append([
            i,
            f"C{random.randint(1, 450):04d}",
            random.randint(1, 50),
            random.randint(1, 10),
            random_date(start, end),
        ])
    write_csv("orders.csv", ["order_id", "customer_id", "product_id", "quantity", "order_date"], rows)


def generate_survey_responses():
    """~2000 survey responses for pivot/aggregation demo."""
    questions = [
        "Product Quality", "Customer Service", "Value for Money",
        "Ease of Use", "Delivery Speed", "Overall Satisfaction",
    ]
    start = datetime(2024, 1, 1)
    end = datetime(2024, 12, 31)

    rows = []
    for i in range(1, 2001):
        rows.append([
            i,
            f"R{random.randint(1, 300):04d}",
            random.choice(questions),
            random.randint(1, 5),
            random_date(start, end),
        ])
    write_csv("survey_responses.csv", ["response_id", "respondent_id", "question", "rating", "date"], rows)


def generate_page_views():
    """~5000 page view events for web analytics funnel demo."""
    pages = ["/home", "/products", "/product-detail", "/cart", "/checkout", "/confirmation",
             "/about", "/contact", "/blog", "/faq"]
    devices = ["desktop", "mobile", "tablet"]
    start = datetime(2024, 1, 1)
    end = datetime(2024, 12, 31)

    rows = []
    for i in range(1, 5001):
        rows.append([
            i,
            f"U{random.randint(1, 500):04d}",
            random.choice(pages),
            random.choice(devices),
            random_date(start, end),
        ])
    write_csv("page_views.csv", ["event_id", "user_id", "page", "device", "timestamp"], rows)


def generate_support_tickets():
    """~500 support tickets for customer 360 demo."""
    categories = ["Billing", "Technical", "Shipping", "Returns", "General", "Account"]
    priorities = ["Low", "Medium", "High", "Critical"]
    start = datetime(2023, 1, 1)
    end = datetime(2024, 12, 31)

    rows = []
    for i in range(1, 501):
        rows.append([
            i,
            f"C{random.randint(1, 450):04d}",
            random.choice(categories),
            random.choice(priorities),
            random_date(start, end),
        ])
    write_csv("support_tickets.csv", ["ticket_id", "customer_id", "category", "priority", "created_date"], rows)


def generate_fuzzy_match_data():
    """Two product lists with intentional name variations for fuzzy matching."""
    internal_products = [
        ("Apple MacBook Pro 16-inch", "MBP16-2024"),
        ("Samsung Galaxy S24 Ultra", "SGS24U"),
        ("Sony WH-1000XM5 Headphones", "SONYWH1000XM5"),
        ("Dell UltraSharp 27 Monitor", "DELLUS27"),
        ("Logitech MX Master 3S", "LOGMXM3S"),
        ("Apple iPad Pro 12.9", "IPADP129"),
        ("Bose QuietComfort 45", "BOSEQC45"),
        ("Microsoft Surface Pro 9", "MSSP9"),
        ("Google Pixel 8 Pro", "GPX8P"),
        ("HP Spectre x360 16", "HPSX360-16"),
        ("Lenovo ThinkPad X1 Carbon", "LENTPX1C"),
        ("Razer Blade 16", "RZRB16"),
        ("Corsair K100 RGB Keyboard", "CRSK100"),
        ("LG C3 65-inch OLED TV", "LGC365"),
        ("Nintendo Switch OLED", "NSWOLED"),
        ("Canon EOS R6 Mark II", "CEOSR6M2"),
        ("DJI Mavic 3 Pro", "DJIM3P"),
        ("Dyson V15 Detect", "DYSONV15"),
        ("Sonos Era 300", "SONOSE300"),
        ("Anker PowerCore 26800", "ANKPC26800"),
        ("SteelSeries Arctis Nova Pro", "SSANP"),
        ("Western Digital Black SN850X", "WDSN850X"),
        ("ASUS ROG Strix G16", "ASUSROGG16"),
        ("Jabra Elite 85t", "JABRE85T"),
        ("Fitbit Charge 6", "FBTC6"),
        ("Garmin Fenix 7X", "GRMFX7X"),
        ("Kindle Paperwhite 2024", "KINDLEPW24"),
        ("Roku Streaming Stick 4K", "ROKUSS4K"),
        ("TP-Link Deco XE75", "TPLXE75"),
        ("Samsung T7 Shield SSD", "SAMT7SH"),
        ("Crucial MX500 1TB SSD", "CRCMX500"),
        ("Seagate Expansion 4TB", "SGTE4TB"),
        ("AMD Ryzen 9 7950X", "AMDR97950X"),
        ("Intel Core i9-14900K", "INTCI914900K"),
        ("NVIDIA GeForce RTX 4090", "NVRTX4090"),
        ("Elgato Stream Deck MK.2", "ELGSD2"),
        ("Blue Yeti X Microphone", "BLUEYETIX"),
        ("Wacom Intuos Pro Medium", "WCMIPM"),
        ("Brother HL-L2350DW Printer", "BRHLL2350"),
        ("Epson EcoTank ET-2850", "EPSONET2850"),
        ("CalDigit TS4 Dock", "CLDGTS4"),
        ("Belkin Thunderbolt 4 Hub", "BLKTB4H"),
        ("APC Back-UPS Pro 1500", "APCBU1500"),
        ("Synology DS923+", "SYNDS923"),
        ("Ubiquiti Dream Machine Pro", "UBDMP"),
        ("Keychron Q1 Pro", "KEYCQ1P"),
        ("Audio-Technica ATH-M50x", "ATATHM50X"),
        ("Shure SM7B Microphone", "SHURESM7B"),
        ("Rode NT-USB Mini", "RODENTUSB"),
        ("Focusrite Scarlett 2i2", "FOCSC2I2"),
    ]

    rows_internal = []
    for i, (name, sku) in enumerate(internal_products, 1):
        rows_internal.append([i, name, sku])
    write_csv("internal_products.csv", ["id", "product_name", "sku"], rows_internal)

    # Create supplier list with intentional variations/typos
    variations = {
        "Apple MacBook Pro 16-inch": "MacBook Pro 16in Apple",
        "Samsung Galaxy S24 Ultra": "Galaxy S24 Ultra Samsung",
        "Sony WH-1000XM5 Headphones": "Sony WH1000XM5 Headphone",
        "Dell UltraSharp 27 Monitor": "Dell Ultra Sharp 27\" Monitor",
        "Logitech MX Master 3S": "Logitech MX Master 3 S",
        "Apple iPad Pro 12.9": "iPad Pro 12.9 inch Apple",
        "Bose QuietComfort 45": "Bose Quiet Comfort 45",
        "Microsoft Surface Pro 9": "MS Surface Pro 9",
        "Google Pixel 8 Pro": "Pixel 8 Pro Google",
        "HP Spectre x360 16": "HP Spectre x 360 16-inch",
        "Lenovo ThinkPad X1 Carbon": "ThinkPad X1 Carbon Lenovo",
        "Razer Blade 16": "Razer Blade 16 Gaming Laptop",
        "Corsair K100 RGB Keyboard": "Corsair K-100 RGB Mechanical Keyboard",
        "LG C3 65-inch OLED TV": "LG OLED C3 65 inch TV",
        "Nintendo Switch OLED": "Nintendo Switch OLED Model",
        "Canon EOS R6 Mark II": "Canon EOS R6 MK II Camera",
        "DJI Mavic 3 Pro": "DJI Mavic3 Pro Drone",
        "Dyson V15 Detect": "Dyson V15 Detect Vacuum",
        "Sonos Era 300": "Sonos Era300 Speaker",
        "Anker PowerCore 26800": "Anker Power Core 26800mAh",
        "SteelSeries Arctis Nova Pro": "Steel Series Arctis Nova Pro Headset",
        "Western Digital Black SN850X": "WD Black SN850X NVMe SSD",
        "ASUS ROG Strix G16": "Asus ROG Strix G16 Laptop",
        "Jabra Elite 85t": "Jabra Elite85t Earbuds",
        "Fitbit Charge 6": "Fitbit Charge6 Fitness Tracker",
        "Garmin Fenix 7X": "Garmin Fenix 7 X Solar",
        "Kindle Paperwhite 2024": "Amazon Kindle Paperwhite (2024)",
        "Roku Streaming Stick 4K": "Roku 4K Streaming Stick+",
        "TP-Link Deco XE75": "TPLink Deco XE-75 Mesh WiFi",
        "Samsung T7 Shield SSD": "Samsung Portable SSD T7 Shield",
        "Crucial MX500 1TB SSD": "Crucial MX-500 1TB SATA SSD",
        "Seagate Expansion 4TB": "Seagate Expansion Portable 4 TB",
        "AMD Ryzen 9 7950X": "AMD Ryzen9 7950X Processor",
        "Intel Core i9-14900K": "Intel Core i9 14900K CPU",
        "NVIDIA GeForce RTX 4090": "Nvidia RTX 4090 Graphics Card",
        "Elgato Stream Deck MK.2": "Elgato StreamDeck MK2",
        "Blue Yeti X Microphone": "Blue YetiX USB Microphone",
        "Wacom Intuos Pro Medium": "Wacom Intuos Pro Med Tablet",
        "Brother HL-L2350DW Printer": "Brother HLL2350DW Laser Printer",
        "Epson EcoTank ET-2850": "Epson Eco Tank ET2850 Printer",
        "CalDigit TS4 Dock": "CalDigit TS4 Thunderbolt Dock",
        "Belkin Thunderbolt 4 Hub": "Belkin TB4 USB-C Hub",
        "APC Back-UPS Pro 1500": "APC BackUPS Pro 1500VA",
        "Synology DS923+": "Synology DiskStation DS923 Plus",
        "Ubiquiti Dream Machine Pro": "Ubiquiti UDM Pro Router",
        "Keychron Q1 Pro": "Keychron Q1Pro Mechanical Keyboard",
        "Audio-Technica ATH-M50x": "Audio Technica ATH M50x Headphones",
        "Shure SM7B Microphone": "Shure SM-7B Dynamic Mic",
        "Rode NT-USB Mini": "Rode NTUSB Mini Microphone",
        "Focusrite Scarlett 2i2": "Focusrite Scarlett 2i2 Audio Interface",
    }

    suppliers = ["TechDistro Inc", "Global Electronics", "DataParts Supply", "MegaWholesale", "ProTech Direct"]
    rows_supplier = []
    for i, (_, variant) in enumerate(variations.items(), 1):
        rows_supplier.append([i, variant, random.choice(suppliers)])
    write_csv("supplier_products.csv", ["supplier_id", "product_name", "supplier"], rows_supplier)


def generate_house_prices():
    """~500 rows of synthetic housing data for the regression ML template.

    Each row's price is generated from a known linear formula plus noise so
    a regression model can recover meaningful coefficients in the demo.
    """
    rows = []
    for i in range(1, 501):
        sqft = round(random.uniform(700, 4500), 1)
        bedrooms = random.randint(1, 5)
        bathrooms = round(random.choice([1.0, 1.5, 2.0, 2.5, 3.0, 3.5]), 1)
        age_years = random.randint(0, 80)
        garage_spaces = random.choice([0, 1, 2, 3])
        # Ground-truth formula: price = 50000 + 180*sqft + 8000*bedrooms +
        # 12000*bathrooms - 1500*age + 6000*garage + N(0, 25000) noise.
        price = (
            50_000
            + 180 * sqft
            + 8_000 * bedrooms
            + 12_000 * bathrooms
            - 1_500 * age_years
            + 6_000 * garage_spaces
            + random.gauss(0, 25_000)
        )
        rows.append([i, sqft, bedrooms, bathrooms, age_years, garage_spaces, round(price, 2)])
    write_csv(
        "house_prices.csv",
        ["house_id", "sqft", "bedrooms", "bathrooms", "age_years", "garage_spaces", "price"],
        rows,
    )


def generate_customer_churn():
    """~500 rows of synthetic churn data for the binary classification ML template.

    Each row's ``churned`` label is a Bernoulli draw from a sigmoid of the
    feature vector + Gaussian noise on the logit, so logistic regression can
    recover the true coefficients while leaving non-trivial irreducible noise.
    """
    rows = []
    for i in range(1, 501):
        tenure_months = random.randint(1, 72)
        monthly_charges = round(random.uniform(20.0, 150.0), 2)
        support_calls = random.randint(0, 10)
        has_contract = random.choice([0, 1])
        # Ground-truth logit:
        #   - longer tenure         -> less churn
        #   - higher monthly charge -> more churn
        #   - more support calls    -> more churn
        #   - has contract          -> less churn
        logit = (
            -1.5
            - 0.05 * tenure_months
            + 0.02 * monthly_charges
            + 0.4 * support_calls
            - 1.2 * has_contract
            + random.gauss(0.0, 0.5)
        )
        prob = 1.0 / (1.0 + math.exp(-logit))
        churned = 1 if random.random() < prob else 0
        rows.append(
            [i, tenure_months, monthly_charges, support_calls, has_contract, churned]
        )
    write_csv(
        "customer_churn.csv",
        [
            "customer_id",
            "tenure_months",
            "monthly_charges",
            "support_calls",
            "has_contract",
            "churned",
        ],
        rows,
    )


def generate_supermarket_sales():
    """~1000 supermarket sales rows for the flagship docs example.

    Uses a dedicated RNG (seed 43) so it doesn't perturb the global-seed
    outputs above; must run LAST in __main__.
    """
    rng = random.Random(43)
    cities = ["Yangon", "Naypyitaw", "Mandalay", "Bago", "Taunggyi"]
    customer_types = ["Member", "Normal"]
    product_lines = [
        "Health and beauty",
        "Electronic accessories",
        "Home and lifestyle",
        "Sports and travel",
        "Food and beverages",
        "Fashion accessories",
    ]
    start = datetime(2024, 1, 1)
    end = datetime(2024, 12, 31)
    delta_days = (end - start).days

    rows = []
    for i in range(1, 1001):
        unit_price = round(rng.uniform(10.0, 100.0), 2)
        quantity = rng.randint(1, 10)
        gross_income = round(unit_price * quantity * 0.05, 2)
        date = (start + timedelta(days=rng.randint(0, delta_days))).strftime("%Y-%m-%d")
        rows.append([
            f"INV-{i:05d}",
            rng.choice(cities),
            rng.choice(customer_types),
            rng.choice(product_lines),
            unit_price,
            quantity,
            gross_income,
            date,
        ])

    for _ in range(30):
        rows.append(list(rng.choice(rows)))
    rng.shuffle(rows)
    write_csv(
        "supermarket_sales.csv",
        ["invoice_id", "city", "customer_type", "product_line", "unit_price", "quantity", "gross_income", "date"],
        rows,
    )


def generate_customer_segments():
    """45 rows in three well-separated clusters for the K-Means custom-node demo.

    Three customer segments (budget / premium / saver) sit at distinct centers in
    (age, annual_income_k, spending_score) space, so K-Means with k=3 recovers them
    cleanly. ``segment`` is the ground-truth label — a string, so the numeric feature
    picker ignores it and it's left in for eyeballing the result. Dedicated RNG
    (seed 44) so it doesn't perturb the global-seed outputs above.
    """
    rng = random.Random(44)
    # segment -> (age, annual_income_k, spending_score) cluster center
    centers = {
        "budget": (25, 28, 35),
        "premium": (45, 95, 82),
        "saver": (58, 70, 22),
    }
    age_sd, income_sd, spend_sd = 3.0, 5.0, 6.0

    rows = []
    for segment, (age_c, income_c, spend_c) in centers.items():
        for _ in range(15):
            age = round(rng.gauss(age_c, age_sd))
            income = round(rng.gauss(income_c, income_sd), 1)
            spending = min(100, max(0, round(rng.gauss(spend_c, spend_sd))))
            rows.append([age, income, spending, segment])

    rng.shuffle(rows)
    rows = [[f"C{i:03d}", *row] for i, row in enumerate(rows, start=1)]
    write_csv(
        "customer_segments.csv",
        ["customer_id", "age", "annual_income_k", "spending_score", "segment"],
        rows,
    )


def generate_bill_of_materials():
    """A multi-level bicycle-factory BOM plus purchase prices for the explode-hierarchy demo.

    Three finished bikes share sub-assemblies (wheels, hubs, a wiring harness used both
    directly and inside the battery pack) and parts that sit at several depths (screws,
    bearings, aluminium), so a one-level join under-counts and only the transitive closure
    gives the right totals. Hand-written, no RNG.
    """
    bom = {
        "city_bike": [
            ("frame_steel", 1), ("wheel_assembly_26", 2), ("drivetrain_3spd", 1),
            ("handlebar_assembly", 1), ("saddle", 1), ("fender_set", 1), ("screw_m5", 8),
        ],
        "road_bike": [
            ("frame_carbon", 1), ("wheel_assembly_28", 2), ("drivetrain_22spd", 1),
            ("handlebar_assembly", 1), ("saddle", 1), ("screw_m5", 6),
        ],
        "e_bike": [
            ("frame_steel", 1), ("wheel_assembly_28", 2), ("drivetrain_3spd", 1),
            ("handlebar_assembly", 1), ("saddle", 1), ("motor_unit", 1), ("battery_pack", 1),
            ("wiring_harness", 1), ("screw_m5", 12),
        ],
        "frame_steel": [("steel_tube", 4.5), ("weld_wire", 0.3), ("paint", 0.5), ("screw_m5", 4)],
        "frame_carbon": [("carbon_sheet", 1.2), ("resin", 0.8), ("paint", 0.3), ("screw_m5", 2)],
        "wheel_assembly_26": [("rim_26", 1), ("hub", 1), ("spoke", 32), ("tyre_26", 1), ("inner_tube_26", 1)],
        "wheel_assembly_28": [("rim_28", 1), ("hub", 1), ("spoke", 28), ("tyre_28", 1), ("inner_tube_28", 1)],
        "rim_26": [("aluminium", 0.6)],
        "rim_28": [("aluminium", 0.5)],
        "hub": [("bearing", 2), ("axle", 1), ("screw_m5", 2)],
        "drivetrain_3spd": [("chain", 1), ("crankset", 1), ("hub_gear_3spd", 1), ("pedal", 2)],
        "drivetrain_22spd": [
            ("chain", 1), ("crankset", 1), ("derailleur", 2), ("cassette", 1), ("shifter", 2), ("pedal", 2),
        ],
        "crankset": [("aluminium", 0.4), ("bearing", 2), ("screw_m5", 4)],
        "handlebar_assembly": [("steel_tube", 0.7), ("grip", 2), ("brake_lever", 2), ("screw_m5", 4)],
        "fender_set": [("steel_sheet", 0.4), ("screw_m5", 4)],
        "motor_unit": [("copper_wire", 0.8), ("magnet", 12), ("bearing", 2), ("motor_housing", 1), ("screw_m5", 6)],
        "battery_pack": [("battery_cell", 40), ("bms_board", 1), ("battery_casing", 1), ("wiring_harness", 1)],
        "wiring_harness": [("copper_wire", 0.2), ("connector", 6)],
    }
    rows = [[assembly, component, qty] for assembly, lines in bom.items() for component, qty in lines]
    write_csv("bom_lines.csv", ["assembly", "component", "qty_per"], rows)

    part_costs = [
        ("steel_tube", "m", 6.40), ("weld_wire", "kg", 9.80), ("paint", "l", 14.50), ("screw_m5", "pcs", 0.06),
        ("carbon_sheet", "m2", 92.00), ("resin", "kg", 31.00), ("spoke", "pcs", 0.35),
        ("tyre_26", "pcs", 17.50), ("inner_tube_26", "pcs", 4.20), ("tyre_28", "pcs", 24.00),
        ("inner_tube_28", "pcs", 4.90), ("aluminium", "kg", 3.10), ("bearing", "pcs", 2.75),
        ("axle", "pcs", 5.60), ("chain", "pcs", 11.90), ("hub_gear_3spd", "pcs", 58.00), ("pedal", "pcs", 7.25),
        ("derailleur", "pcs", 46.00), ("cassette", "pcs", 39.00), ("shifter", "pcs", 28.50),
        ("grip", "pcs", 3.40), ("brake_lever", "pcs", 9.90), ("saddle", "pcs", 22.00),
        ("steel_sheet", "m2", 12.30), ("copper_wire", "kg", 10.80), ("magnet", "pcs", 1.95),
        ("motor_housing", "pcs", 34.00), ("battery_cell", "pcs", 3.15), ("bms_board", "pcs", 27.00),
        ("battery_casing", "pcs", 19.50), ("connector", "pcs", 0.85),
    ]
    write_csv("part_costs.csv", ["part", "unit", "unit_cost"], [list(row) for row in part_costs])


def generate_store_locations():
    """Eight Dutch stores and 240 customers by longitude and latitude, for the spatial nodes demo.

    Most customers live around a store, so they fall inside its 15 km service area; one in six is
    placed anywhere in the country and is served by its nearest store instead.
    """
    rng = random.Random(42)
    stores = [
        ("S01", "Amsterdam", 4.9041, 52.3676), ("S02", "Rotterdam", 4.4777, 51.9244),
        ("S03", "Utrecht", 5.1214, 52.0907), ("S04", "Eindhoven", 5.4697, 51.4416),
        ("S05", "Groningen", 6.5665, 53.2194), ("S06", "Zwolle", 6.0830, 52.5168),
        ("S07", "Maastricht", 5.6910, 50.8514), ("S08", "Arnhem", 5.8987, 51.9851),
    ]
    write_csv("store_locations.csv", ["store_id", "store_city", "store_lon", "store_lat"], [list(s) for s in stores])

    rows = []
    for i in range(1, 241):
        if i % 6 == 0:
            lon, lat = rng.uniform(3.9, 6.9), rng.uniform(51.0, 53.3)
        else:
            _, _, store_lon, store_lat = rng.choice(stores)
            lon, lat = rng.gauss(store_lon, 0.12), rng.gauss(store_lat, 0.07)
        rows.append([f"C{i:04d}", round(lon, 5), round(lat, 5), rng.randint(1, 12)])
    write_csv("store_customers.csv", ["customer_id", "lon", "lat", "orders_last_year"], rows)


if __name__ == "__main__":
    print("Generating template data files...")
    generate_sales_data()
    generate_customers()
    generate_employees()
    generate_products()
    generate_orders()
    generate_survey_responses()
    generate_page_views()
    generate_support_tickets()
    generate_fuzzy_match_data()
    generate_house_prices()
    generate_customer_churn()
    generate_supermarket_sales()
    generate_customer_segments()
    generate_bill_of_materials()
    generate_store_locations()
    print("Done!")
