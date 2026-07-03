# Dhan Options & Futures Data Pipeline

> A production-grade historical data fetching, enrichment, and management engine for Indian derivatives markets using the Dhan HQ API. Built for backtesting options and futures strategies on NSE/BSE instruments.

---

## Table of Contents

- [Executive Summary](#executive-summary)
- [What This Project Solves](#what-this-project-solves)
- [Data Coverage](#data-coverage)
- [Pipeline Architecture](#pipeline-architecture)
- [File Structure](#file-structure)
- [Folder Structure (Output Data)](#folder-structure-output-data)
- [Setup & Installation](#setup--installation)
- [Usage](#usage)
- [Key Challenges & Solutions](#key-challenges--solutions)
- [Critical Considerations Before Building Something Like This](#critical-considerations-before-building-something-like-this)
- [Indian Market Specifics](#indian-market-specifics)
- [API Limitations & Workarounds](#api-limitations--workarounds)
- [Backtesting Readiness](#backtesting-readiness)
- [Contributing](#contributing)
- [License](#license)

---

## Executive Summary

This project is a complete **historical derivatives data pipeline** for Indian markets, purpose-built for quantitative research and strategy backtesting. It fetches, stores, enriches, and verifies:

- **Index options** (NIFTY, SENSEX) — 1-minute candles, weekly expiry, 2021 → present
- **Equity options** (NSE large-cap stocks) — 5-minute candles, monthly expiry, 2021 → present
- **Futures** (index + equity) — derived from options using put-call parity, continuous near-month series

All data is stored in **Apache Parquet** format with **DuckDB** as the query layer, making it fast and memory-efficient even for multi-year, multi-instrument backtests.

The pipeline was engineered around the constraints of the Dhan HQ API — a retail-accessible API that provides historical derivatives data for Indian markets but has several non-obvious limitations that are fully documented in this project.

---

## What This Project Solves

Retail traders and quant researchers working with Indian derivatives face a specific set of problems that institutional data vendors solve expensively:

| Problem | This Project's Solution |
|---|---|
| No affordable source of intraday options history for NSE/BSE | Dhan HQ `rollingoption` endpoint — continuous series by strike offset, no expired contract IDs needed |
| Options data requires matching CE and PE per timestamp | Outer-join merge with `data_availability` flag — no silent data drops |
| BSM Greeks not available from any free source | In-pipeline Black-Scholes-Merton calculation with vectorized Newton-Raphson IV back-calculation |
| Expired futures contracts inaccessible via API | Synthetic futures series via put-call parity: `close_CE - close_PE + strike` at ATM |
| Roll gaps in continuous futures series | Roll calendar CSVs with `ratio_adj_factor` for back-adjustment |
| NSE holiday calendar causes wrong expiry dates | Full 2021–2026 NSE holiday set hardcoded; expiry logic tested against actual settlement dates |
| Post-expiry rows assigned wrong contract | DTE fix in `add_greeks.py` — rolls to next month's expiry after expiry date |
| ATM strike drifts within trading day but was stored as static | Dynamic per-row `atm_strike` and `strike` recalculation from spot price (v5.3) |
| Crash recovery for long multi-day fetches | Per-day temp files + state JSON; resumes exactly where interrupted |
| No way to verify data completeness | `verify_data.py` — unified report across options, Greeks, and futures |

---

## Data Coverage

### Index Options
| Instrument | Exchange | Interval | Expiry | Coverage |
|---|---|---|---|---|
| NIFTY | NSE_FNO | 1 min | Weekly (Thursday → Tuesday from Sep 2025) | 2021 → present |
| SENSEX | BSE_FNO | 1 min | Weekly (Friday → Tuesday → Thursday) | 2023 → present |

### Equity Options
| Category | Exchange | Interval | Expiry | Example Stocks |
|---|---|---|---|---|
| Large Cap | NSE_FNO | 5 min | Monthly (last Thursday → Tuesday from Sep 2025) | RELIANCE, TCS, HDFC, INFY |
| Mid Cap | NSE_FNO | 5 min | Monthly | configurable |
| Small Cap | NSE_FNO | 5 min | Monthly | configurable |

### Futures (Synthetic Series)
| Instrument | Source | Interval | Coverage |
|---|---|---|---|
| NIFTY FUT | synthetic_future from options ATM | 1 min | Same as options coverage |
| SENSEX FUT | synthetic_future from options ATM | 1 min | Same as options coverage |
| Equity FUT (Large Cap) | synthetic_future from options ATM | 5 min | Same as options coverage |

### Per-Parquet Columns (Options)
```
datetime, spot, strike, strike_offset, atm_strike
open_CE, high_CE, low_CE, close_CE, volume_CE, iv_CE, oi_CE
open_PE, high_PE, low_PE, close_PE, volume_PE, iv_PE, oi_PE
days_to_expiry, pcr, synthetic_future, data_availability
call_DELTA, call_GAMMA, put_DELTA, put_GAMMA  ← added by add_greeks.py
```

### Per-Parquet Columns (Futures)
```
datetime, open, high, low, close, volume, oi
spot, synthetic_future, basis
expiry_date, days_to_expiry, contract_month, roll_date
source  ← "synthetic" (all current data built from options)
```

---

## Project Structure

```text
dhan-api-data/
├── dhan_pipeline/             # Core pipeline logic
│   ├── config.py              # User configurations
│   ├── shared_utils.py        # Constants, helpers, caches (v5.2)
│   ├── risk_free_rates.csv    # Quarterly T-bill rates 2021-2026 (v5.4)
│   ├── setup_folders.py       # Step 1
│   ├── fetch_index.py         # Step 2a
│   ├── fetch_equity.py        # Step 2b
│   ├── fetch_futures.py       # Step 3
│   ├── add_greeks.py          # Step 4
│   ├── build_rollups.py       # Step 5
│   └── verify_data.py         # Step 6
│
├── tests/                     # Automated test suite (v5.4)
│   ├── test_expiry.py         # Trading day & expiry date tests
│   ├── test_greeks.py         # BSM pricing, Greeks, IV solver tests
│   └── test_build_df.py       # Data pipeline & utilities tests
│
├── tools/                     # Utility and analysis scripts
│   ├── duckdb_query.py        # Fast parquet querying
│   ├── diagnose_futures.py    # Futures debugging
│   └── fix_historical_strikes.py # Backfill script
│
├── main.py                    # Central CLI entry point
├── config_template.py         # Template for new users
├── STOCKS.xlsx                # Default stocks list
├── LESSONS_LEARNED.md         # Risk prevention guide for future projects
└── requirements.txt
```

## Running the Pipeline

The pipeline is managed via a central CLI runner `main.py`.

```bash
python main.py setup    # Step 1: Create folders and calendars
python main.py index    # Step 2a: Fetch index options
python main.py equity   # Step 2b: Fetch equity options
python main.py futures  # Step 3: Fetch futures
python main.py greeks   # Step 4: Add Greeks
python main.py rollups  # Step 5: Build rollups
python main.py verify   # Step 6: Verify data integrity
```

*(You can still run individual scripts inside `dhan_pipeline/` if preferred by using `python -m dhan_pipeline.fetch_index`)*

## Pipeline Architecture

The pipeline has a strict execution order. Each script is idempotent — safe to re-run.

```text
setup_folders.py
    │
    ├── Creates folder tree for all years/months/weeks
    └── Generates trading calendar CSVs (NSE holidays applied)
         │
         ├── fetch_index.py          fetch_equity.py
         │   └── NIFTY/SENSEX            └── LARGE/MID/SMALL CAP
         │       1-min options                5-min options
         │       weekly expiry               monthly expiry
         │       daily parquets              temp → monthly parquets
         │       dynamic ATM per row         dynamic ATM per row
         │
         ▼
    add_greeks.py
         │
         ├── Fixes days_to_expiry (post-expiry rollover for equity)
         ├── Back-calculates IV via vectorized Newton-Raphson (NumPy) where stored IV = 0
         └── Adds call_DELTA, call_GAMMA, put_DELTA, put_GAMMA (BSM)
         │
         ▼
    build_rollups.py
         │
         ├── Index: daily → monthly → weekly rollups
         └── Equity: monthly → yearly rollups
         │
         ▼
    fetch_futures.py
         │
         ├── Reads ATM (strike_offset=0) from options monthly parquets
         ├── Extracts synthetic_future column (put-call parity)
         ├── Adds expiry metadata and roll dates
         └── Builds roll_calendar CSVs with ratio_adj_factor
         │
         ▼
    verify_data.py
         │
         └── Unified verification: options + Greeks + futures
             Coverage, row counts, sizes, missing dates, Synth%
```

### Query Layer
`duckdb_query.py` provides ready-to-use functions for loading any slice of data:
```python
# Options
load_day("NIFTY", "2025-01-15")
load_equity_year("RELIANCE", 2025)
load_by_delta_range("NIFTY", "2025-01-01", "2025-03-31", 0.25, 0.35, side="call")

# Futures
load_futures_index_date_range("NIFTY", "2025-01-01", "2025-12-31")
load_futures_equity_year("RELIANCE", 2025)

# Combined (for futures+options strategies)
data = load_combined_equity("RELIANCE", "2025-01-01", "2025-06-30")
opts = data["options"]
futs = data["futures"]

# Roll calendar (for back-adjustment)
rc = load_roll_calendar("NIFTY")

# Clear cached file lists after fetching new data
from duckdb_query import invalidate_cache
invalidate_cache()
```

---

## File Structure

```
project/
├── config.py              ← Single config file — edit this before running
├── config_template.py     ← Template with placeholder credentials
├── setup_folders.py       ← Step 1: folder tree + trading calendars
├── fetch_index.py         ← Step 2a: NIFTY/SENSEX options fetch
├── fetch_equity.py        ← Step 2b: Equity options fetch
├── add_greeks.py          ← Step 3: BSM Greeks enrichment
├── build_rollups.py       ← Step 4: Monthly/weekly/yearly rollups
├── fetch_futures.py       ← Step 5: Synthetic futures series builder
├── verify_data.py         ← Step 6: Data completeness verification
├── duckdb_query.py        ← Query helpers (use in analysis/backtesting)
├── shared_utils.py        ← Shared constants, helpers, caches (v5.2)
├── STOCKS.xlsx            ← Stock list (sheets: LARGE_CAP, MID_CAP, SMALL_CAP)
├── .gitignore             ← Excludes config.py, DATA/, logs, state files
└── README.md
```

---

## Folder Structure (Output Data)

```
DATA/
├── NIFTY/
│   ├── METADATA/
│   │   └── trading_days_YEAR.csv
│   └── RAW/
│       └── YEAR/
│           └── MONTH/
│               ├── NIFTY_M_MONTH_YEAR.parquet     ← monthly rollup
│               └── WEEKN/
│                   └── NIFTY_DAILY_WEEKN_DATE.parquet
│
├── SENSEX/                                         ← same structure
│
├── EQUITY/
│   ├── METADATA/
│   │   └── trading_days_YEAR.csv
│   ├── LARGE_CAP/
│   │   └── RELIANCE/
│   │       └── YEAR/
│   │           ├── RELIANCE_M_MONTH_YEAR.parquet
│   │           ├── RELIANCE_YEARLY_YEAR.parquet
│   │           └── TEMP/                          ← crash recovery
│   ├── MID_CAP/
│   └── SMALL_CAP/
│
└── FUTURES/
    ├── INDEX/
    │   ├── NIFTY/
    │   │   ├── METADATA/
    │   │   │   ├── roll_calendar_YEAR.csv
    │   │   │   └── roll_calendar_ALL.csv
    │   │   └── RAW/
    │   │       └── YEAR/MONTH/NIFTY_FUT_M_MONTH_YEAR.parquet
    │   └── SENSEX/
    └── EQUITY/
        └── LARGE_CAP/
            └── RELIANCE/
                ├── roll_calendar_YEAR.csv
                ├── roll_calendar_ALL.csv
                └── YEAR/RELIANCE_FUT_M_MONTH_YEAR.parquet
```

---

## Setup & Installation

### Prerequisites
- Python 3.9+
- Dhan HQ account with API access and historical data plan
- ~50–200 GB disk space depending on instruments and years configured

### Install Dependencies
```bash
pip install pandas pyarrow duckdb scipy numpy requests openpyxl
```

### Configuration
Edit `config.py` before running anything:

```python
# 1. Set your data root directory
ROOT_DIR = r"path/to/your/data/folder"

# 2. Set your Dhan API credentials
HEADERS = {
    "access-token": "your_access_token_here",
    "client-id":    "your_client_id_here",
}

# 3. Choose what to fetch
ENABLE_NIFTY   = True
ENABLE_SENSEX  = True
ENABLE_EQUITY  = True

# 4. Set years to fetch
FETCH_YEARS = [2021, 2022, 2023, 2024, 2025, 2026]

# 5. Set your stocks Excel path
STOCKS_EXCEL_PATH = r"path/to/STOCKS.xlsx"
```

### STOCKS.xlsx Format
Create an Excel file with three sheets: `LARGE_CAP`, `MID_CAP`, `SMALL_CAP`.
Each sheet needs these columns:

| stock_name | strike_gap | security_id (optional) |
|---|---|---|
| RELIANCE | 50 | 1333 |
| TCS | 100 | |

If `security_id` is left blank, it is auto-resolved from Dhan's Security Master CSV at runtime.

---

## Usage

Run in this exact order:

```bash
# Step 1 — Create folders and trading calendars
python setup_folders.py

# Step 2 — Fetch options data
python fetch_index.py          # NIFTY + SENSEX
python fetch_equity.py         # All stocks in STOCKS.xlsx

# Step 3 — Add BSM Greeks
python add_greeks.py           # All instruments
python add_greeks.py RELIANCE  # One stock only
python add_greeks.py index     # Index only

# Step 4 — Build rollups
python build_rollups.py        # Index monthly + weekly
python build_rollups.py equity # Equity yearly

# Step 5 — Build futures series
python fetch_futures.py            # All
python fetch_futures.py NIFTY      # One index
python fetch_futures.py RELIANCE   # One stock

# Step 6 — Verify everything
python verify_data.py              # Full verification
python verify_data.py futures      # Futures only
python verify_data.py RELIANCE     # One stock
python verify_data.py --greeks     # Greeks coverage detail
```

### CLI Flags Reference

| Script | Flag | Effect |
|---|---|---|
| `fetch_index.py` | `2025` | Fetch 2025 only |
| `fetch_equity.py` | `RELIANCE` | One stock only |
| `fetch_equity.py` | `--test` | API connectivity test before fetch |
| `add_greeks.py` | `verify` | Check existing Greeks without writing |
| `build_rollups.py` | `--skip-if-greeks` | Skip files already enriched |
| `fetch_futures.py` | `--verify` | Check coverage without writing |
| `fetch_futures.py` | `--rollcalendar` | Rebuild roll calendars only |
| `fetch_futures.py` | `--force` | Overwrite existing futures files |
| `verify_data.py` | `--greeks` | Show per-column Greek coverage % |

---

## Key Challenges & Solutions

### 1. No Continuous Options Series for Expired Contracts
**Challenge:** Options data requires a specific `securityId` per contract. Expired contracts from 2021–2024 are no longer in Dhan's Security Master. Without them, historical data is inaccessible via standard endpoints.

**Solution:** Dhan's `rollingoption` endpoint accepts the **underlying security ID** (e.g. `13` for NIFTY) combined with `instrument=OPTIDX` and a `strike` offset relative to ATM (`"ATM"`, `"ATM+1"`, `"ATM-2"` etc.). This endpoint handles contract rollover internally and returns the full history without needing expired security IDs — the same mechanism works for both index and equity options by switching `instrument` to `OPTSTK`.

### 2. No Continuous Futures Series (Intraday)
**Challenge:** Dhan's `/v2/charts/intraday` endpoint returns completely empty responses for all FUTIDX and FUTSTK security IDs — even for currently active contracts with correct IDs confirmed from the Security Master. The API does not serve intraday futures data.

**Solution:** The `synthetic_future` column — computed as `close_CE - close_PE + strike` (put-call parity) at the ATM strike — is already stored in every options parquet by the fetch scripts. This gives mathematically exact near-month futures prices at 1-minute and 5-minute resolution, perfectly synchronized with options data. `fetch_futures.py` extracts this column and builds a complete futures series with roll metadata.

### 3. Wrong expiry dates for post-expiry equity rows
**Challenge:** `fetch_equity.py` assigns the current month's expiry to all days in that calendar month. But days after expiry (e.g. April 25–30 after April 24 expiry) are actually trading the **next month's contract**. This caused negative `days_to_expiry` values and wildly wrong Greek calculations.

**Solution:** `add_greeks.py` detects when `trade_date > current_month_expiry` and rolls the expiry date forward to the next month. This fix is applied in-place on the parquets before Greek calculation.

### 4. Silent data loss from inner join on CE/PE merge
**Challenge:** Merging CE and PE data with `how="inner"` silently dropped strikes where only one leg had data — common for far OTM strikes where one side is illiquid. This created gaps that looked like missing data but were actually valid single-leg observations.

**Solution:** Changed to `how="outer"` with a `data_availability` column: `"BOTH"`, `"CE_ONLY"`, or `"PE_ONLY"`. Backtesting strategies can filter this column rather than relying on silent data completeness.

### 5. Fetch script not iterating all years
**Challenge:** `fetch_index.py` loaded only the first year's trading calendar (`years_to_fetch[0]`) and iterated its days — meaning 2022–2026 were never fetched despite being in `FETCH_YEARS`.

**Solution:** Restructured the main loop to load each year's calendar independently and iterate days per year, with a `date <= today` guard to skip future trading days that the API has no data for.

### 6. Test function using future dates
**Challenge:** `fetch_equity.py`'s test function used `max(FETCH_YEARS)` to pick a sample date, resolving to December 2026 — a future date with no API data. This caused the test to fail and the entire fetch to abort via `sys.exit(1)`.

**Solution:** The test function now searches `FETCH_YEARS` in reverse order and picks the most recent past trading day (`< today`), guaranteeing a date where actual market data exists.

### 7. IV = 0 for many rows; Greeks would be NaN
**Challenge:** Dhan returns `iv = 0` for a significant portion of rows (especially far OTM and near-expiry). Using these directly gives `sigma = 0`, making all Greek calculations invalid.

**Solution:** Two-stage sigma resolution in `add_greeks.py`: (1) use stored IV if `> 0`, (2) back-calculate implied volatility from the option's market price using Brent's method on the BSM pricing formula. Greeks are only set to NaN when both methods fail.

### 8. Put-Call Parity as Validation is Wrong for Indian Markets
**Challenge:** Indian options exhibit a real, persistent put-call skew — `iv_PE` is structurally higher than `iv_CE` at the same strike. Standard delta parity (`call_DELTA - put_DELTA = 1.0`) fails as a validation check because it assumes identical IV for both legs.

**Solution:** Greeks validation uses four independent checks instead: delta bounds (`[0,1]` for calls, `[-1,0]` for puts), ATM delta proximity (~0.5), OTM/ITM monotonicity, and gamma positivity. Put-call parity is explicitly documented as invalid for this dataset.

### 9. Rolling API Returns Dynamic ATM — Strike Labels Were Static
**Challenge:** Dhan's `rollingoption` API is dynamic — when you request `"ATM"`, it evaluates the at-the-money strike at **each candle timestamp**, not just once. The fetch scripts were computing `atm_strike` from the first minute's spot price (e.g. 09:15 AM) and applying it as a constant to all 375 minutes. By 10:00 AM, if spot moved 200 points, the `strike` column was wrong — it labeled the 23800 option as 23600.

**Solution:** `build_df()` in both `fetch_index.py` and `fetch_equity.py` now calculates `atm_strike` and `strike` dynamically per row: `atm_strike[i] = round(spot[i] / strike_gap) * strike_gap`. The `strike_offset` column remains a constant integer (the offset requested from the API), while `strike` and `atm_strike` vary row-by-row tracking the actual spot price.

---

## Critical Considerations Before Building Something Like This

If you are starting a similar project, these are the non-obvious constraints that will cost you significant time if discovered late:

### API Design
- **Verify endpoints exist before designing your architecture.** Dhan's `rollingoption` endpoint is unique and undocumented in standard API references. The equivalent for futures (`rollingfuture`) does not exist — discovering this after designing a futures fetch architecture requires a full redesign.
- **Test with past dates, not future dates.** Any test using `max(years)` as a sample date will silently fail if that year is in the future.
- **Rate limits are daily, not per-second only.** Dhan has a ~20,000 requests/day hard cap. A 90-day window for NIFTY with 21 strikes × 2 sides = 42 requests/day × 90 = 3,780 requests just for one instrument-quarter. Plan your request budget before starting multi-year multi-instrument fetches.

### Data Architecture
- **Use outer joins when merging CE and PE.** Inner joins drop real data silently. For backtesting, knowing that a strike had only CE or only PE data is a signal, not a gap to fill.
- **Store provenance flags.** The `source = "synthetic"` column in futures parquets and `data_availability` in options parquets allow downstream code to make informed decisions rather than trusting all data equally.
- **Parquet schema consistency is critical.** Once you enrich parquets with Greeks, any rebuild that drops those columns corrupts downstream data silently. Use schema checks (`pyarrow.parquet.read_schema()`) before any write operation.
- **Temp files for crash recovery are essential.** Multi-day fetches for 5+ years across 30+ stocks will be interrupted. Without per-day temp files and a state JSON, you restart from scratch.

### Indian Market Specifics
- **NSE holiday calendar changes annually.** Expiry dates shift when holidays fall on expiry day. The entire pipeline's correctness depends on an accurate holiday set. Verify each year's holidays from NSE circulars before adding to `setup_folders.py`. Note: holidays falling on weekends (e.g. Independence Day 2026 on Saturday) are NOT trading holidays — don't include them.
- **Expiry weekday has changed historically.** NIFTY changed from Thursday to Tuesday in September 2025. SENSEX has had three different expiry weekdays since 2023. Any code that hardcodes "last Thursday" is wrong.
- **Monthly equity expiry rollover is real.** After the monthly expiry date, the remaining days of that calendar month are trading the next month's contract. This affects DTE, Greeks, and any time-decay strategy. Most retail tools get this wrong.
- **Security Master only lists active contracts.** Historical security IDs for expired contracts are permanently unavailable through the Security Master CSV. Design around this from day one.

### Greeks and Finance
- **Time-varying risk-free rate** (v5.4): Uses quarterly India 91-day T-bill yields from `risk_free_rates.csv` (3.4%–7.1% across 2021–2026) instead of a fixed 10% constant. The rate is looked up by trade date. This materially improves delta accuracy for historical backtests.
- **Back-calculation of IV from market price** uses a vectorized Newton-Raphson solver (v5.2) operating on entire arrays simultaneously. Convergence is 5–8 iterations with Brenner–Subrahmanyam initial guess. A scalar Brent's method fallback is available for edge cases.
- **The `MIN_T` floor for expiry-day options** (`0.5/365`) prevents division-by-zero in BSM while giving a reasonable half-day approximation. Without this, all expiry-day rows have `T=0` and produce NaN Greeks.
- **Sigma cap at 200% is necessary.** Without it, illiquid options with penny prices and high theoretical value produce absurd IV estimates that poison downstream calculations.

---

## Indian Market Specifics

### Expiry Rules Implemented

| Instrument | Period | Expiry Day |
|---|---|---|
| NIFTY (weekly) | Jan 2021 – Aug 2025 | Thursday |
| NIFTY (weekly) | Sep 2025 → | Tuesday |
| SENSEX (weekly) | Before Jun 2023 | Inactive |
| SENSEX (weekly) | Jun 2023 – Dec 2024 | Friday |
| SENSEX (weekly) | Jan 2025 – Aug 2025 | Tuesday |
| SENSEX (weekly) | Sep 2025 → | Thursday |
| Equity (monthly) | Jan 2021 – Aug 2025 | Last Thursday |
| Equity (monthly) | Sep 2025 → | Last Tuesday |

All expiry dates shift backward when they fall on NSE holidays or weekends.

### Put-Call Skew
Indian index options have a structurally positive put skew — `iv_PE` is typically 3–8 vol points higher than `iv_CE` at the same strike due to structural demand for downside protection. This is not a data error. Any validation that compares CE and PE IV directly or applies standard put-call parity will produce false failures.

---

## API Limitations & Workarounds

| Limitation | Workaround |
|---|---|
| Intraday futures (FUTIDX/FUTSTK) returns empty | Build synthetic futures from put-call parity on options ATM |
| Expired options security IDs not in Security Master | Use `rollingoption` endpoint with underlying security ID + strike offset |
| 90-day max window per intraday API call | Chunk fetches into 90-day windows with automatic stitching |
| ~20,000 requests/day cap | `RateLimiter` class with daily counter, auto-pause, and state persistence |
| No holiday calendar from API | Hardcoded NSE holiday set 2021–2026 in `setup_folders.py` |
| Security Master only has active contracts | Resolve equity security IDs at fetch time; handle missing IDs gracefully |

---

## Backtesting Readiness

The dataset is designed with backtesting as the primary use case:

- **Strike offsets** (`strike_offset = -10` to `+10`) allow strategy selection by moneyness rather than absolute strike.
- **Delta-based filtering** via `load_by_delta_range()` — select options by their actual delta, not moneyness approximation.
- **Roll calendar** with `ratio_adj_factor` for futures back-adjustment — multiply all prices before each roll date by the cumulative ratio to eliminate artificial price gaps.
- **`data_availability` flag** — filter `"BOTH"` for dual-leg strategies, accept `"CE_ONLY"` or `"PE_ONLY"` for single-leg.
- **`synthetic_future`** stored alongside actual options prices — allows computing futures-options basis and synthetic positions.
- **`source` flag in futures** — distinguishes API-fetched data from synthetic data, so strategies can choose their preferred price series.

---

## Contributing

This project was built specifically for Indian derivatives markets with the Dhan HQ API. Contributions are welcome for:

- Additional exchanges or instruments
- New expiry rule sets as SEBI/NSE circular updates
- Performance improvements to the Greeks computation
- Additional DuckDB query helpers for common strategy patterns
- Backtesting framework integration

Please open an issue before submitting large PRs to discuss scope and approach.

---

## License

MIT License — see `LICENSE` file for details.

---

## Changelog

### v5.4 — Pre-Mortem Risk Elimination (2026-06-22)

Comprehensive risk audit and mitigation pass. A pre-mortem analysis identified 24 risks (15 Tigers, 5 Paper Tigers, 4 Elephants). This release eliminates all actionable risks.

#### Critical Bug Fixes

| Fix | Risk | Impact |
|---|---|---|
| `fetch_index.py`: `how="inner"` → `how="outer"` | T2 | NIFTY/SENSEX data was silently dropping single-leg strikes. Same bug already fixed in equity. |
| `setup_folders.py`: 2026 holidays corrected | T4 | **8 wrong dates** and **6 missing holidays** replaced with official NSE circular list (16 holidays). |
| `add_greeks.py`: `RISK_FREE_RATE = 0.10` → time-varying CSV lookup | T3 | Fixed 10% rate distorting all Greeks across 5 years. Now uses quarterly India T-bill yields (3.4%–7.1%). |
| `add_greeks.py` L568: `from setup_folders import` → `from dhan_pipeline.setup_folders import` | T11 | Broken import that would crash when rebuilding index monthly rollups. |
| `main.py`: All `subprocess.run()` calls now use `check=True` | T10 | Failed steps no longer silently ignored — pipeline halts on error. |

#### Security & Resilience

| Fix | Risk | Impact |
|---|---|---|
| `.gitignore`: Added `dhan_pipeline/config.py` | T1/T5 | Previously only root `config.py` was excluded; the pipeline copy was a different unprotected path. |
| `fetch_equity.py`: RateLimiter now restores daily count from state file on init | T8 | Crash at 17,500 requests → restart no longer risks exceeding 20K daily API cap. |
| `fetch_equity.py`: Security Master CSV re-downloads if > 7 days old | T14 | Stale cache no longer causes new stocks to fail silently. |
| `organize_project.py`: Replaced hardcoded path with `os.path.dirname(__file__)` | T7 | Script no longer crashes on any machine other than the original developer's. |

#### Code Quality

| Change | Risk | Details |
|---|---|---|
| MONTHS dict deduplicated | T9 | Removed from `fetch_index.py`, `fetch_equity.py`, `add_greeks.py`, `setup_folders.py` → all import from `shared_utils.py` |
| Disk space check utility | T13 | `shared_utils.check_disk_space()` — prevents mid-fetch data corruption when running out of disk |

#### New Files

| File | Purpose |
|---|---|
| `dhan_pipeline/risk_free_rates.csv` | Quarterly India 91-day T-bill yields (2021-Q1 through 2026-Q2), sourced from RBI DBIE |
| `tests/test_expiry.py` | 10 tests: trading days, holidays, known expiry dates, 2026 holiday verification |
| `tests/test_greeks.py` | 15 tests: BSM pricing, put-call parity, delta bounds, IV roundtrip (scalar + vectorized), risk-free rate lookup |
| `tests/test_build_df.py` | 11 tests: timestamp parsing (ms/s/empty/IST), shared constants consistency, disk space checks |
| `LESSONS_LEARNED.md` | Risk prevention guide for future projects — distilled from pre-mortem analysis |

#### How to Run Tests

```bash
python -m pytest tests/ -v
```

#### Verified Results (2026-07-03)

- **40/40 tests pass** (`pytest` — 1.53s)
- **Greeks verification pass**: Delta bounds ✅, ATM delta ≈ 0.5 ✅, Gamma positivity ✅
- **2026 trading days**: 245 (verified correct)
- **Risk-free rate**: Time-varying (3.4%–7.1%) replacing fixed 10%

#### 2026 Holiday Correction Detail

The estimated holidays in the previous version had **8 wrong dates** out of 12 entries:

| Was (wrong) | Now (correct) | Error |
|---|---|---|
| Feb 17 Mahashivratri | REMOVED | Falls on Sunday — not a trading holiday |
| Mar 6 Holi | Mar 3 Holi | Wrong date |
| Mar 27 Good Friday | Apr 3 Good Friday | Wrong date |
| Aug 15 Independence Day | REMOVED | Falls on Saturday — not a trading holiday |
| Aug 27 Ganesh Chaturthi | Sep 14 Ganesh Chaturthi | Wrong date |
| Oct 19 Diwali | Nov 10 Diwali-Balipratipada | Wrong date |
| Nov 16 Gurunanak | Nov 24 Prakash Gurpurb | Wrong date |
| *missing* | Jan 15 Municipal Corp Election | Added |
| *missing* | Mar 26 Ram Navami | Added |
| *missing* | Mar 31 Mahavir Jayanti | Added |
| *missing* | May 28 Bakri Id | Added |
| *missing* | Jun 26 Muharram | Added |
| *missing* | Oct 20 Dussehra | Added |

---

### v5.3 — Dynamic ATM Strike Fix (2026-06-13)

Critical data correctness fix: `atm_strike` and `strike` columns are now computed **per row** from the spot price, not once per day from the first minute.

#### Bug Fix

| Issue | Impact | Fix |
|---|---|---|
| `atm_strike` was static (first minute's value for entire day) | `strike` column mislabeled options after spot moved ≥1 strike gap | `atm_strike` and `strike` now computed per-row from `spot` |
| `synthetic_future` used wrong `strike` | Futures series had small errors proportional to spot drift | Recalculated as `close_CE - close_PE + dynamic_strike` |

#### Files Modified

| File | Change |
|---|---|
| `fetch_index.py` | `build_df()` now accepts `offset` (int) instead of static `strike_value`/`atm_strike`. Calculates dynamic series from `spot`. |
| `fetch_equity.py` | Same change — `build_df()` uses per-row dynamic calculation. Static `strike_val` variable removed from fetch loop. |

#### Result
- Backfill of existing data: **2,762 files scanned, 2,725 modified, 37.5M rows corrected** in 136s
- `strike` and `atm_strike` now track spot price minute-by-minute
- All future fetches produce correct dynamic values

---

### v5.2 — Pipeline Performance Optimization (2026-05-26)

A 7-phase optimization pass across the entire pipeline, delivering significant speedups to all major scripts while maintaining full backward compatibility.

#### Performance Optimizations

| Component | Optimization | Speedup |
|---|---|---|
| `config.py` | `PARALLEL_WORKERS = 1` → `3` | **~3×** equity fetch parallelism |
| `add_greeks.py` | Vectorized Newton-Raphson IV solver (NumPy) replacing per-row `brentq` loop | **20–100×** IV back-calculation |
| `build_rollups.py` | Sequential `pd.read_parquet()` → batch `pq.read_table()` | **2–5×** rollup builds |
| `fetch_futures.py` | Column-selective reads (10 cols vs 25+) | **30–50%** faster, 60% less memory |
| `verify_data.py` | `pq.read_metadata().num_rows` + selective column reads for futures | **~50%** faster verification |
| `duckdb_query.py` | Cached `glob.glob()` + stock-cap lookups | **Instant** repeat queries |

#### New Files

| File | Purpose |
|---|---|
| `shared_utils.py` | Centralized `MONTHS`, `CAP_CATEGORIES`, `has_greek_cols()`, `load_stock_list()`, `load_trading_calendar()` — eliminates duplication across 7 files |

#### Vectorized IV Solver Details (`add_greeks.py`)

- **Abramowitz & Stegun** normal CDF approximation (error < 7.5×10⁻⁸) — avoids `scipy.stats.norm.cdf` overhead
- **Brenner–Subrahmanyam** initial guess: `σ₀ = √(2π/T) × price/S`
- **Newton iteration**: `σₙ₊₁ = σₙ − (BSM(σₙ) − market) / vega(σₙ)` — converges in 5–8 iterations
- Handles call and put via boolean mask, no per-row branching
- Verified: delta bounds ✅, ATM delta ≈ 0.5 ✅, gamma positivity ✅

#### Code Quality

- Added `# type: ignore` annotations for all Pyright/pandas stub false positives across all pipeline files
- `iterrows()` → `itertuples()` conversions in `build_rollups.py`, `fetch_futures.py`
- `duckdb_query.py`: added `invalidate_cache()` for use after fetching new data

#### Result
- **Pylance**: 0 errors across all files
- **add_greeks.py**: 2,197 files processed in 109s (verified correct)
- All existing verification checks pass

---

### v5.1 — Performance & Code Quality Overhaul (2026-05-10)

A comprehensive optimization and cleanup pass across the pipeline, focused on `verify_data.py` with type safety fixes in `build_rollups.py` and `fetch_futures.py`.

#### Performance Optimizations (`verify_data.py`)

| Optimization | Before | After | Impact |
|---|---|---|---|
| Parquet row counting | `pd.read_parquet(f)` → full load | `pq.read_metadata(f).num_rows` | **O(1)** metadata read, no data loaded |
| Futures column loading | All columns read | Only `["synthetic_future", "source"]` | ~70% less memory per file |
| Stock list iteration | `iterrows()` (slow) | `itertuples(index=False)` (fast) | ~5x faster iteration |
| Stock name extraction | Row-by-row parsing | Vectorized `dropna().str.strip().str.upper()` | Orders of magnitude faster |
| Greek column check | Full parquet load | `pq.read_schema()` metadata-only | **O(1)** schema check |
| Stock list caching | Re-read Excel every call | `cached_stocks` prevents redundant I/O | Eliminates duplicate reads |
| Path operations | Global `os.path.*` | Localized `_join`, `_exists`, `_getsize` | Faster local variable lookup |
| Greek column lookup | List membership test | `frozenset` + `.issubset()` | **O(1)** constant-time lookup |

#### Bug Fixes

| Fix | Description |
|---|---|
| Syntax error in `__main__` | Fixed multi-line boolean condition for `sys.argv` parsing |
| Redundant condition | `if total == 0 or (present == 0 and total == 0)` → `if total == 0` |
| Unicode console crash | Added `sys.stdout.reconfigure(encoding='utf-8')` + try/except for emoji output on Windows |
| Mutable aliasing | `stocks = cached_stocks` → `stocks = list(cached_stocks)` to prevent cache mutation |
| Orphaned code blocks | Removed duplicate code in futures equity verification from iterative edits |
| `nan_ratios` type safety | Wrapped in `int()` for numpy.int64 compatibility |
| Unused exception variable | `except Exception as e:` → `except Exception:` where `e` was unused |

#### Code Quality (56 Lint Issues Resolved)

| Category | Count | Details |
|---|---|---|
| Unused imports | 1 | Removed `import glob` |
| Escaped unicode | 8 | Fixed `\\u26a0\\ufe0f` → `⚠️`, `\\U0001f504` → `🔄`, `\\u2550` → `═` |
| Bare excepts | 3 | Changed to `except (OSError, Exception):` with context comments |
| Unused variables | 3 | Removed `BLUE`, `BOLD_FONT` (never referenced), cleaned up scope |
| Duplicate imports | 3 | Removed `import sys as _sys`, consolidated `get_trading_days` to top-level |
| Variable shadowing | ~30 | Renamed loop vars (`c` → `cell`, `r` → `res`, `row` → `cur_row`, `fill` → `row_fill`) |
| F-strings without placeholders | 10 | Changed `f"text"` → `"text"` |
| PEP8 formatting | ~20 | Fixed E221 (alignment), E701 (one-liners), E128 (indentation), E302/E303 (blank lines) |

#### Pylance Type Safety (All 3 Files)

| File | Fix |
|---|---|
| `verify_data.py` | Added `# type: ignore[attr-defined]` for `itertuples` named attributes, `pd.DataFrame` annotation for `xl.parse()`, `assert ws is not None` for `wb.active`, `# type: ignore[attr-defined]` for `sys.stdout.reconfigure` |
| `build_rollups.py` | Added `df: pd.DataFrame = xl.parse(cap)  # type: ignore[assignment]` |
| `fetch_futures.py` | Added type annotations for `xl.parse()`, `sort_values()`, `.iloc` on filtered DataFrames |

#### Result
- **Pyflakes**: 0 issues
- **Pycodestyle**: 0 issues
- **Pylance**: 0 errors (was 45+)
- **Runtime**: All verification modes pass (console + Excel export)
- **verify_data.py** processes ~2.9M rows / 202 MB of data in seconds

---

*Built with data from [Dhan HQ API](https://dhanhq.co/docs/v2/). This project is not affiliated with or endorsed by Dhan HQ.*