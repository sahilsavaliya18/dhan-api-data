# ============================================================
#  config_template.py
#
#  SETUP INSTRUCTIONS:
#    1. Copy this file and rename the copy to: config.py
#    2. Fill in YOUR values where you see placeholders
#    3. Never commit config.py to Git (it's in .gitignore)
#
#  COPY COMMAND:
#    Windows : copy config_template.py config.py
#    Mac/Linux: cp config_template.py config.py
# ============================================================


# ── DATA STORAGE PATH ────────────────────────────────────────
# Full path to the folder where all parquet data will be saved.
# This folder can grow to 50–200 GB depending on instruments
# and years configured. Choose a drive with sufficient space.
#
# Windows example : r"D:\Trading\Data\DHAN_DATA"
# Mac/Linux example: "/home/yourname/trading/dhan_data"

ROOT_DIR = r"YOUR_DATA_ROOT_PATH_HERE"


# ── INDEX CONFIGURATION ─────────────────────────────────────
# Do not modify these unless NSE/BSE changes expiry rules.
# Expiry rules are already updated through 2026.

INDEX_CONFIG = {
    "NIFTY": {
        "security_id": 13,
        "exchange_segment": "NSE_FNO",
        "instrument": "OPTIDX",
        "strike_gap": 100,
        "name": "NIFTY",
        "expiry_rules": [
            {"from_date": "2021-01-01", "to_date": "2025-08-31", "weekly_day": 3},  # Thursday
            {"from_date": "2025-09-01", "to_date": "2099-12-31", "weekly_day": 1},  # Tuesday
        ]
    },
    "SENSEX": {
        "security_id": 51,
        "exchange_segment": "BSE_FNO",
        "instrument": "OPTIDX",
        "strike_gap": 100,
        "name": "SENSEX",
        "expiry_rules": [
            {"from_date": "2021-01-01", "to_date": "2023-05-31", "weekly_day": None},
            {"from_date": "2023-06-01", "to_date": "2024-12-31", "weekly_day": 4},  # Friday
            {"from_date": "2025-01-01", "to_date": "2025-08-31", "weekly_day": 1},  # Tuesday
            {"from_date": "2025-09-01", "to_date": "2099-12-31", "weekly_day": 3},  # Thursday
        ]
    }
}


# ── WHAT TO FETCH — TOGGLE ON/OFF ───────────────────────────
# Set True/False depending on what data you want to collect.

ENABLE_NIFTY   = True    # Fetch NIFTY options (1-min, weekly expiry)
ENABLE_SENSEX  = False   # Fetch SENSEX options (1-min, weekly expiry)
ENABLE_EQUITY  = True    # Fetch equity options (5-min, monthly expiry)

ENABLE_INDEX_FUTURES  = True   # Build NIFTY/SENSEX futures from options
ENABLE_EQUITY_FUTURES = True   # Build equity futures from options


# ── FETCH MODE ───────────────────────────────────────────────
# "years"      → fetch all years listed in FETCH_YEARS
# "date_range" → fetch only the range in FETCH_START / FETCH_END

FETCH_MODE  = "years"
FETCH_YEARS = [2021, 2022, 2023, 2024, 2025, 2026]

FETCH_START = "2025-01-01"   # only used if FETCH_MODE = "date_range"
FETCH_END   = "2025-03-31"   # only used if FETCH_MODE = "date_range"


# ── INTERVAL SETTINGS ────────────────────────────────────────
INTERVAL            = "1"    # 1-min candles for index options
INDEX_INTERVAL      = "1"
STRIKE_OFFSETS      = list(range(-10, 11))   # ATM-10 to ATM+10

EQUITY_INTERVAL       = "5"               # 5-min candles for equity
EQUITY_STRIKE_OFFSETS = list(range(-10, 11))
EQUITY_INSTRUMENT     = "OPTSTK"


# ── EQUITY EXPIRY RULES ───────────────────────────────────────
# weekday: 0=Monday, 1=Tuesday, 2=Wednesday, 3=Thursday, 4=Friday

EQUITY_EXPIRY_RULES = [
    {"from_date": "2021-01-01", "to_date": "2025-08-31", "monthly_day": 3},  # Last Thursday
    {"from_date": "2025-09-01", "to_date": "2099-12-31", "monthly_day": 1},  # Last Tuesday
]


# ── FILE PATHS ────────────────────────────────────────────────
# Full path to your STOCKS.xlsx file.
# This file must have sheets: LARGE_CAP, MID_CAP, SMALL_CAP
# Required columns per sheet: stock_name, strike_gap
# Optional column: security_id (auto-resolved if blank)
#
# Windows example : r"D:\Trading\STOCKS.xlsx"
# Mac/Linux example: "/home/yourname/trading/STOCKS.xlsx"

STOCKS_EXCEL_PATH = r"YOUR_STOCKS_EXCEL_PATH_HERE"

# Security Master URL — do not change unless Dhan updates it
SECURITY_MASTER_URL = "https://images.dhan.co/api-data/api-scrip-master-detailed.csv"


# ── DHAN API CREDENTIALS ──────────────────────────────────────
# Get these from your Dhan account:
#   1. Log in at dhan.co
#   2. Go to Developer → API → Generate Token
#   3. Copy your access-token and client-id here
#
# IMPORTANT: Never share these credentials publicly.
#            This file (config.py) is in .gitignore for this reason.
#            If your token is accidentally exposed, regenerate it
#            immediately from your Dhan account dashboard.

HEADERS = {
    "Content-Type": "application/json",
    "access-token": "YOUR_DHAN_ACCESS_TOKEN_HERE",
    "client-id":    "YOUR_DHAN_CLIENT_ID_HERE",
}


# ── RATE LIMIT SETTINGS ───────────────────────────────────────
# Dhan's hard cap is ~20,000 requests/day.
# 18,000 gives a safety buffer for retries and re-runs.
# Do not increase DAILY_REQUEST_LIMIT above 19,000.

DAILY_REQUEST_LIMIT = 18000
PARALLEL_WORKERS    = 1      # Stocks fetched in parallel (keep at 1 to start)
MAX_REQ_PER_SECOND  = 10     # Hard cap (Dhan allows ~20/sec)


# ── RETRY SETTINGS ────────────────────────────────────────────
MAX_RETRIES   = 3
RETRY_DELAY   = 5    # seconds between retries
REQUEST_DELAY = 0.5  # seconds between consecutive API calls


# ── FUTURES CONFIGURATION ─────────────────────────────────────
# Note: Dhan's intraday endpoint does not serve FUTIDX/FUTSTK data.
# Futures series are built synthetically from options using:
#   synthetic_future = close_CE - close_PE + strike  (put-call parity, ATM)
# This gives exact 1-min/5-min futures prices from your options data.

FUTURES_CONFIG = {
    "INDEX": {
        "NIFTY": {
            "security_id":      13,
            "exchange_segment": "NSE_FNO",
            "instrument":       "FUTIDX",
            "interval":         "1",
            "enabled":          True,
        },
        "SENSEX": {
            "security_id":      51,
            "exchange_segment": "BSE_FNO",
            "instrument":       "FUTIDX",
            "interval":         "1",
            "enabled":          True,
        },
    },
    "EQUITY": {
        "exchange_segment": "NSE_FNO",
        "instrument":       "FUTSTK",
        "interval":         "5",
        "cap_filter":       ["LARGE_CAP"],  # only large caps have liquid futures
    },
    "CHUNK_DAYS":          90,    # Dhan intraday API max days per call
    "ENRICH_FROM_OPTIONS": True,  # cross-validate with options synthetic_future
}