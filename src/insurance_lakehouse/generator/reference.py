"""Static reference data and value distributions used by the generator."""

COVERAGES = [
    ("LIAB", "Liability Only", 450.0),
    ("COLL", "Collision", 820.0),
    ("COMP", "Comprehensive", 640.0),
    ("FULL", "Full Coverage", 1350.0),
    ("UMUI", "Uninsured Motorist", 280.0),
]

# State -> region. Used for agents and the regional KPI marts.
STATE_REGION = {
    "CA": "West", "WA": "West", "OR": "West", "AZ": "West",
    "TX": "South", "FL": "South", "GA": "South", "NC": "South",
    "NY": "Northeast", "NJ": "Northeast", "MA": "Northeast", "PA": "Northeast",
    "IL": "Midwest", "OH": "Midwest", "MI": "Midwest", "MN": "Midwest",
}
STATES = list(STATE_REGION)

VEHICLES = {
    "Toyota": ["Camry", "Corolla", "RAV4"],
    "Honda": ["Civic", "Accord", "CR-V"],
    "Ford": ["F-150", "Escape", "Focus"],
    "Chevrolet": ["Silverado", "Malibu", "Equinox"],
    "Tesla": ["Model 3", "Model Y"],
    "BMW": ["3 Series", "X5"],
}

RISK_TIERS = ["LOW", "MEDIUM", "HIGH"]
RISK_WEIGHTS = [0.5, 0.35, 0.15]
RISK_MULTIPLIER = {"LOW": 0.85, "MEDIUM": 1.0, "HIGH": 1.4}

MARITAL_STATUS = ["SINGLE", "MARRIED", "DIVORCED", "WIDOWED"]
CLAIM_TYPES = ["COLLISION", "THEFT", "VANDALISM", "WEATHER", "LIABILITY"]
# Share of claims by type, and the mean claim amount (USD) per type.
CLAIM_TYPE_WEIGHTS = [0.45, 0.10, 0.10, 0.20, 0.15]
CLAIM_MEAN_AMOUNT = {
    "COLLISION": 5200, "THEFT": 9800, "VANDALISM": 1800, "WEATHER": 3100, "LIABILITY": 7400,
}

# Default annual claim probability per active policy. With the premium and severity
# assumptions above this gives a loss ratio of roughly 60 to 70 percent.
ANNUAL_CLAIM_RATE = 0.12
