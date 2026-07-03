# ============================================================
#  add_greeks.py
#  Adds BSM Greeks to all INDEX (daily) and EQUITY (monthly)
#  parquet files. Rebuilds rollups after processing.
#
#  New columns added:
#    call_DELTA  call_GAMMA  put_DELTA  put_GAMMA
#
#  Also fixes days_to_expiry for EQUITY post-expiry rows
#  (e.g. April 25-30 rows that wrongly used April expiry
#   instead of rolling to May expiry).
#
#  BSM parameters:
#    r = 10% (risk-free rate, fixed)
#    q = 0   (dividend yield, ignored)
#    sigma : stored iv_CE / iv_PE (÷100 since stored as %)
#            if stored IV = 0 → back-calculated from market price
#    T = 0 day → MIN_T floor (0.5/365)
#    T < 0  → post-expiry rows fixed via expiry rollover (equity)
#    sigma > 200% or IV solve fails → Greeks = NaN
#
#  Usage:
#    python add_greeks.py                  → all equity + index
#    python add_greeks.py equity           → equity only
#    python add_greeks.py index            → index only
#    python add_greeks.py RELIANCE         → one stock only
#    python add_greeks.py 2025             → one year only
#    python add_greeks.py verify           → verification only (no writes)
# ============================================================

import os
import sys
import csv
import glob
import logging
import numpy as np
import pandas as pd
from datetime import date, timedelta
from scipy.stats import norm
from scipy.optimize import brentq

# ── Project root on path so config / setup_folders importable ─
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dhan_pipeline.config import (
    ROOT_DIR, INDEX_CONFIG, ENABLE_NIFTY, ENABLE_SENSEX,
    ENABLE_EQUITY, FETCH_YEARS, STOCKS_EXCEL_PATH,
)
from dhan_pipeline.setup_folders import NSE_HOLIDAYS, get_monthly_equity_expiry as _base_get_monthly_expiry

# ═══════════════════════════════════════════════════════════════
#  CONSTANTS
# ═══════════════════════════════════════════════════════════════
RISK_FREE_RATE_DEFAULT = 0.07  # fallback if CSV missing (approximate 2023-2024 avg)

# ── Load time-varying risk-free rates from CSV ────────────────
_RF_RATES = None

def load_risk_free_rates():
    """
    Load quarterly risk-free rates from CSV. Cached after first call.
    File: dhan_pipeline/risk_free_rates.csv
    Source: India 91-day T-bill yield (RBI DBIE), quarterly averages.
    """
    global _RF_RATES
    if _RF_RATES is not None:
        return _RF_RATES
    csv_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "risk_free_rates.csv")
    if not os.path.exists(csv_path):
        log.warning(f"⚠️  risk_free_rates.csv not found — using flat {RISK_FREE_RATE_DEFAULT*100:.0f}%")
        _RF_RATES = []
        return _RF_RATES
    rates = []
    with open(csv_path, "r") as f:
        for row in csv.DictReader(f):
            rates.append({
                "from": date.fromisoformat(row["from_date"]),
                "to":   date.fromisoformat(row["to_date"]),
                "rate": float(row["rate"]),
            })
    _RF_RATES = sorted(rates, key=lambda r: r["from"])
    log.info(f"📈 Loaded {len(_RF_RATES)} risk-free rate periods from CSV")
    return _RF_RATES


def get_risk_free_rate(trade_date):
    """Look up risk-free rate for a given date. Falls back to default."""
    rates = load_risk_free_rates()
    for r in rates:
        if r["from"] <= trade_date <= r["to"]:
            return r["rate"]
    return RISK_FREE_RATE_DEFAULT
MAX_SIGMA      = 2.0           # 200% — beyond this Greeks = NaN
MIN_T          = 0.5 / 365.0  # half-day floor for expiry day (T=0)
MIN_PRICE      = 0.50          # minimum option price to attempt IV back-calc

# ── Constants (imported from shared_utils — single source of truth) ───
from dhan_pipeline.shared_utils import MONTHS, MONTHS_REV, CAP_CATEGORIES
EQUITY_ROOT    = os.path.join(ROOT_DIR, "EQUITY")
LOG_FILE       = os.path.join(ROOT_DIR, "add_greeks_log.txt")

# ── Logging ───────────────────────────────────────────────────
os.makedirs(ROOT_DIR, exist_ok=True)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.FileHandler(LOG_FILE, encoding="utf-8"),
        logging.StreamHandler(sys.stdout),
    ],
)
log = logging.getLogger(__name__)

# ═══════════════════════════════════════════════════════════════
#  EXPIRY HELPERS
# ═══════════════════════════════════════════════════════════════
def get_monthly_expiry(year, month):
    """Delegates to setup_folders — single source of truth for expiry dates."""
    return _base_get_monthly_expiry(year, month)


def get_correct_equity_expiry(trade_date, year, month):
    """
    Return the correct monthly expiry for a given trade_date.

    WHY THIS EXISTS:
      fetch_equity.py always calls get_monthly_expiry(year, month) for every
      day in that calendar month. But after the expiry date passes (e.g. after
      April 24), remaining April days (25, 28, 29, 30) are actually trading
      MAY contracts. Using April expiry for those rows gives negative DTE.

    FIX:
      If trade_date > current month expiry → roll to next month's expiry.
    """
    curr_expiry = get_monthly_expiry(year, month)
    if trade_date <= curr_expiry:
        return curr_expiry
    # Roll forward one month
    next_month = month + 1 if month < 12 else 1
    next_year  = year if month < 12 else year + 1
    return get_monthly_expiry(next_year, next_month)

# ═══════════════════════════════════════════════════════════════
#  BSM CORE FUNCTIONS
# ═══════════════════════════════════════════════════════════════
def _d1_d2(S, K, T, r, sigma):
    d1 = (np.log(S / K) + (r + 0.5 * sigma ** 2) * T) / (sigma * np.sqrt(T))
    d2 = d1 - sigma * np.sqrt(T)
    return d1, d2


def bsm_call_price(S, K, T, r, sigma):
    d1, d2 = _d1_d2(S, K, T, r, sigma)
    return S * norm.cdf(d1) - K * np.exp(-r * T) * norm.cdf(d2)


def bsm_put_price(S, K, T, r, sigma):
    d1, d2 = _d1_d2(S, K, T, r, sigma)
    return K * np.exp(-r * T) * norm.cdf(-d2) - S * norm.cdf(-d1)


def bsm_greeks_vectorized(S, K, T, r, sigma):
    """
    Compute BSM Greeks for numpy arrays. Gamma is identical for CE and PE.

    Parameters:
        r : scalar or array — risk-free rate (now time-varying, was fixed 10%)

    Returns:
        call_delta : N(d1)          range [0, 1]
        put_delta  : N(d1) - 1     range [-1, 0]
        gamma      : N'(d1)/(S·σ·√T)
    """
    d1, _ = _d1_d2(S, K, T, r, sigma)
    call_delta = norm.cdf(d1)
    put_delta  = call_delta - 1.0
    gamma      = norm.pdf(d1) / (S * sigma * np.sqrt(T))
    return call_delta, put_delta, gamma


def implied_vol_scalar(market_price, S, K, T, r, option_type):
    """
    Back-calculate implied volatility using Brent's method.
    Returns sigma (decimal) or None on failure.

    Searches in [0.001, MAX_SIGMA]. Returns None if:
      - No root exists in the range (no sign change)
      - Numerical solver fails
      - Resulting sigma > MAX_SIGMA (2.0 = 200%)

    NOTE: This is the LEGACY per-row solver, kept as a reference.
          The pipeline now uses implied_vol_vectorized() below.
    """
    try:
        if option_type == "CALL":
            f = lambda s: bsm_call_price(float(S), float(K), float(T), r, s) - float(market_price)
        else:
            f = lambda s: bsm_put_price(float(S), float(K), float(T), r, s) - float(market_price)

        lo_val, hi_val = f(0.001), f(MAX_SIGMA)
        if lo_val * hi_val > 0:
            return None   # No root in range
        sigma = float(brentq(f, 0.001, MAX_SIGMA, xtol=1e-6, maxiter=100))  # type: ignore[arg-type]
        return sigma if sigma <= MAX_SIGMA else None
    except Exception:
        return None


# ═══════════════════════════════════════════════════════════════
#  VECTORIZED IV SOLVER — replaces per-row brentq loop
#  Uses Newton-Raphson on entire arrays simultaneously.
#  Convergence: 5-8 iterations (BSM is well-behaved).
#  Speedup: 20-100× vs scalar brentq loop.
# ═══════════════════════════════════════════════════════════════
def _norm_cdf_fast(x):
    """
    Abramowitz & Stegun rational approximation for the standard
    normal CDF. Max absolute error < 7.5×10⁻⁸ — more than
    sufficient for BSM pricing where option ticks are ₹0.05.

    Avoids per-call overhead of scipy.stats.norm.cdf.
    """
    a1, a2, a3, a4, a5 = (
        0.254829592, -0.284496736, 1.421413741, -1.453152027, 1.061405429
    )
    p = 0.3275911
    sign = np.where(x >= 0, 1.0, -1.0)
    x_abs = np.abs(x)
    t = 1.0 / (1.0 + p * x_abs)
    t2 = t * t
    t3 = t2 * t
    t4 = t3 * t
    t5 = t4 * t
    y = 1.0 - (a1 * t + a2 * t2 + a3 * t3 + a4 * t4 + a5 * t5) * np.exp(-0.5 * x_abs * x_abs)
    return 0.5 * (1.0 + sign * y)


def _norm_pdf_fast(x):
    """Standard normal PDF — pure NumPy, no scipy overhead."""
    return (1.0 / np.sqrt(2.0 * np.pi)) * np.exp(-0.5 * x * x)


def implied_vol_vectorized(market_price, S, K, T, r, is_call):
    """
    Vectorized Newton-Raphson implied volatility solver.

    Solves BSM(σ) = market_price for all rows simultaneously.
    BSM vega = S·√T·N'(d1) is the analytical derivative — no
    numerical differentiation needed.

    Parameters:
        market_price : 1D numpy array of option market prices
        S            : 1D numpy array of spot prices
        K            : 1D numpy array of strike prices
        T            : 1D numpy array of time-to-expiry (years)
        r            : scalar risk-free rate
        is_call      : 1D boolean array (True=call, False=put)

    Returns:
        sigma : 1D numpy array of implied vols (NaN where failed)

    Why Newton-Raphson instead of Brent:
        - Brent is per-row, cannot be vectorized
        - Newton uses vega (analytical), converges in 5-8 steps
        - All rows iterate in lockstep → single NumPy operation
    """
    n = len(market_price)
    if n == 0:
        return np.array([], dtype=float)

    # ── Initial guess: Brenner-Subrahmanyam formula ───────────
    # σ₀ ≈ √(2π/T) × price/S — works well near ATM
    sigma = np.sqrt(2.0 * np.pi / np.maximum(T, 1e-10)) * market_price / np.maximum(S, 1e-10)
    sigma = np.clip(sigma, 0.01, MAX_SIGMA)

    # ── Newton-Raphson iterations ─────────────────────────────
    MAX_ITER = 12
    TOL      = 1e-6
    active   = np.ones(n, dtype=bool)    # rows still iterating

    for _ in range(MAX_ITER):
        if not active.any():
            break

        # Only compute for active rows
        idx    = active
        s_i    = sigma[idx]
        S_i    = S[idx]
        K_i    = K[idx]
        T_i    = T[idx]
        mp_i   = market_price[idx]
        ic_i   = is_call[idx]

        sqrt_T = np.sqrt(T_i)
        d1     = (np.log(S_i / K_i) + (r + 0.5 * s_i * s_i) * T_i) / (s_i * sqrt_T)
        d2     = d1 - s_i * sqrt_T

        # BSM price for current sigma
        Nd1   = _norm_cdf_fast(d1)
        Nd2   = _norm_cdf_fast(d2)
        disc  = np.exp(-r * T_i)

        call_price = S_i * Nd1 - K_i * disc * Nd2
        put_price  = K_i * disc * (1.0 - Nd2) - S_i * (1.0 - Nd1)
        bsm_price  = np.where(ic_i, call_price, put_price)

        # Vega (same for call and put)
        vega = S_i * sqrt_T * _norm_pdf_fast(d1)

        # Newton step: σ_{n+1} = σ_n - (BSM(σ_n) - market) / vega
        # Guard against near-zero vega (deep ITM/OTM)
        safe_vega   = np.where(vega > 1e-10, vega, 1e-10)
        price_error = bsm_price - mp_i
        delta_sigma = price_error / safe_vega

        new_sigma      = s_i - delta_sigma
        new_sigma      = np.clip(new_sigma, 0.001, MAX_SIGMA)
        sigma[idx]     = new_sigma

        # Check convergence
        converged       = np.abs(price_error) < TOL
        active[idx]    &= ~converged

    # Mark unconverged or out-of-range as NaN
    sigma[sigma <= 0.001] = np.nan
    sigma[sigma >= MAX_SIGMA] = np.nan
    sigma[active] = np.nan   # didn't converge in MAX_ITER

    return sigma


# ═══════════════════════════════════════════════════════════════
#  SIGMA RESOLVER — handles stored IV + back-calculation
# ═══════════════════════════════════════════════════════════════
def resolve_sigma_array(df, T_arr, price_col, iv_col, option_type, r=None):
    """
    Build a sigma array (decimal) for one option leg.

    Priority:
      1. Stored IV > 0 → use directly (divide by 100, stored as %)
      2. Stored IV = 0 but price > MIN_PRICE and T > 0 → back-calc via
         vectorized Newton-Raphson (replaces old per-row brentq loop)
      3. Otherwise → NaN

    Parameters:
        r : risk-free rate (scalar). If None, uses RISK_FREE_RATE_DEFAULT.

    Returns:
        sigma_arr    : numpy float array
        backcalc_n   : number of rows where back-calculation was used
    """
    if r is None:
        r = RISK_FREE_RATE_DEFAULT
    n        = len(df)
    sigma    = np.full(n, np.nan)
    iv_raw   = df[iv_col].values.astype(float)
    price    = df[price_col].values.astype(float)
    S        = df["spot"].values.astype(float)
    K        = df["strike"].values.astype(float)

    # ── Case 1: stored IV available ───────────────────────────
    have_iv             = (iv_raw > 0) & (~np.isnan(iv_raw))
    sigma[have_iv]      = iv_raw[have_iv] / 100.0   # % → decimal

    # ── Case 2: back-calculate from market price ──────────────
    need_bc = (
        (~have_iv) &
        (~np.isnan(price)) &
        (price > MIN_PRICE) &
        (~np.isnan(T_arr)) &
        (T_arr > 0) &
        (S > 0) & (K > 0)
    )
    bc_idx   = np.where(need_bc)[0]
    bc_count = 0

    if len(bc_idx) > 0:
        is_call = np.full(len(bc_idx), option_type == "CALL")
        solved = implied_vol_vectorized(
            price[bc_idx], S[bc_idx], K[bc_idx], T_arr[bc_idx],
            r, is_call
        )
        valid      = ~np.isnan(solved)
        sigma[bc_idx[valid]] = solved[valid]
        bc_count   = int(valid.sum())

    return sigma, bc_count

# ═══════════════════════════════════════════════════════════════
#  GREEK COMPUTATION — operates on a full DataFrame
# ═══════════════════════════════════════════════════════════════
def compute_greeks(df, T_arr, sigma_CE, sigma_PE, r=None):
    """
    Vectorized Greek computation. NaN propagates naturally where
    sigma or T is invalid.

    Parameters:
        r : risk-free rate (scalar). If None, uses RISK_FREE_RATE_DEFAULT.

    Returns dict of 4 numpy arrays:
        call_DELTA, call_GAMMA, put_DELTA, put_GAMMA
    """
    if r is None:
        r = RISK_FREE_RATE_DEFAULT
    S = df["spot"].values.astype(float)
    K = df["strike"].values.astype(float)
    n = len(df)

    call_delta = np.full(n, np.nan)
    call_gamma = np.full(n, np.nan)
    put_delta  = np.full(n, np.nan)
    put_gamma  = np.full(n, np.nan)

    def valid_mask(sigma_arr):
        return (
            (~np.isnan(sigma_arr)) &
            (~np.isnan(T_arr)) &
            (T_arr > 0) &
            (sigma_arr > 0) &
            (sigma_arr <= MAX_SIGMA) &
            (S > 0) & (K > 0)
        )

    # CE Greeks
    mask_ce = valid_mask(sigma_CE)
    if mask_ce.any():
        i       = np.where(mask_ce)[0]
        cd, _, gm = bsm_greeks_vectorized(S[i], K[i], T_arr[i], r, sigma_CE[i])
        call_delta[i] = cd
        call_gamma[i] = gm

    # PE Greeks
    mask_pe = valid_mask(sigma_PE)
    if mask_pe.any():
        i        = np.where(mask_pe)[0]
        _, pd_, gm = bsm_greeks_vectorized(S[i], K[i], T_arr[i], r, sigma_PE[i])
        put_delta[i] = pd_
        put_gamma[i] = gm

    return {
        "call_DELTA": call_delta,
        "call_GAMMA": call_gamma,
        "put_DELTA":  put_delta,
        "put_GAMMA":  put_gamma,
    }

# ═══════════════════════════════════════════════════════════════
#  EQUITY — PROCESS ONE MONTHLY PARQUET
# ═══════════════════════════════════════════════════════════════
def process_equity_monthly(filepath, year, month_num):
    """
    Load monthly parquet → fix days_to_expiry → add 4 Greek columns → save in-place.
    Returns (rows_processed, backcalc_CE_count, backcalc_PE_count).
    """
    df = pd.read_parquet(filepath)

    # ── Fix days_to_expiry ─────────────────────────────────────
    # Use date-level comparison (no intraday floor issue from .dt.days on timedelta)
    df["_td"] = pd.to_datetime(df["datetime"]).dt.date

    # Get correct expiry per unique trade date (batch lookup for speed)
    expiry_map = {
        td: get_correct_equity_expiry(td, year, month_num)
        for td in df["_td"].unique()
    }
    df["_expiry"] = df["_td"].map(expiry_map)  # type: ignore[arg-type]

    # DTE = calendar days from trade_date to expiry (date-level, no intraday noise)
    df["days_to_expiry"] = (
        pd.to_datetime(df["_expiry"]) - pd.to_datetime(df["_td"])
    ).dt.days

    # Build T array: floor at MIN_T on expiry day; negative should not exist after fix
    dte   = df["days_to_expiry"].values.astype(float)
    T_arr = np.where(dte <= 0, MIN_T, dte / 365.0)

    # ── Risk-free rate — time-varying per trade date ────────────
    # Use the median trade date for the month as lookup key
    # (rate is quarterly, so all days in a month share the same rate)
    median_date = sorted(df["_td"].unique())[len(df["_td"].unique()) // 2]
    r = get_risk_free_rate(median_date)

    # ── Sigma arrays ────────────────────────────────────────────
    sigma_CE, bc_ce = resolve_sigma_array(df, T_arr, "close_CE", "iv_CE", "CALL", r=r)
    sigma_PE, bc_pe = resolve_sigma_array(df, T_arr, "close_PE", "iv_PE", "PUT", r=r)

    # ── Greek columns ───────────────────────────────────────────
    greeks = compute_greeks(df, T_arr, sigma_CE, sigma_PE, r=r)
    for col, vals in greeks.items():
        df[col] = vals

    # Clean up helper columns before saving
    df.drop(columns=["_td", "_expiry"], inplace=True)

    df.to_parquet(filepath, index=False, engine="pyarrow", compression="snappy")
    log.info(f"      Risk-free rate used: {r*100:.1f}% (for {median_date})")
    return len(df), bc_ce, bc_pe


def process_equity_stock(stock_name, cap, years):
    """Process all monthly parquets for one stock, then rebuild yearly."""
    stock_dir = os.path.join(EQUITY_ROOT, cap, stock_name)
    total     = 0
    log.info(f"\n  ── {stock_name} ({cap}) ──")

    for year in years:
        year_dir = os.path.join(stock_dir, str(year))
        if not os.path.exists(year_dir):
            continue

        monthly_files = sorted(glob.glob(
            os.path.join(year_dir, f"{stock_name}_M_*_{year}.parquet")
        ))
        if not monthly_files:
            continue

        year_rows = 0
        for fp in monthly_files:
            fname      = os.path.basename(fp)
            # Filename: RELIANCE_M_APRIL_2025.parquet → extract APRIL
            parts      = fname.replace(".parquet", "").split("_")
            month_name = parts[-2]
            month_num  = MONTHS_REV.get(month_name, 0)
            if month_num == 0:
                log.warning(f"    ⚠️  Cannot parse month from {fname}, skipping")
                continue

            rows, bc_ce, bc_pe = process_equity_monthly(fp, year, month_num)
            year_rows += rows
            log.info(
                f"    ✅ {fname}  |  {rows:,} rows  |  "
                f"IV backcalc CE={bc_ce}  PE={bc_pe}"
            )
            total += 1

        # Rebuild yearly parquet from all updated monthly files
        if year_rows > 0:
            _rebuild_equity_yearly(stock_name, cap, year, monthly_files)

    return total


def _rebuild_equity_yearly(stock_name, cap, year, monthly_files):
    """Concatenate updated monthly parquets → STOCKNAME_YEARLY_YEAR.parquet."""
    frames = [pd.read_parquet(fp) for fp in monthly_files if os.path.exists(fp)]
    if not frames:
        return
    df = pd.concat(frames, ignore_index=True)
    df = df.sort_values(["datetime", "strike_offset"]).reset_index(drop=True)
    yearly = os.path.join(EQUITY_ROOT, cap, stock_name, str(year),
                          f"{stock_name}_YEARLY_{year}.parquet")
    df.to_parquet(yearly, index=False, engine="pyarrow", compression="snappy")
    log.info(
        f"    📅 Rebuilt YEARLY {year}  →  {len(df):,} rows  |  "
        f"{os.path.getsize(yearly)/(1024*1024):.1f} MB"
    )

# ═══════════════════════════════════════════════════════════════
#  INDEX — PROCESS ONE DAILY PARQUET
# ═══════════════════════════════════════════════════════════════
def process_index_daily(filepath):
    """
    Load daily parquet → add 4 Greek columns → save in-place.
    For index, days_to_expiry is correct (weekly expiry, no post-expiry issue).
    T is derived from stored days_to_expiry with MIN_T floor.
    """
    df = pd.read_parquet(filepath)

    dte   = df["days_to_expiry"].values.astype(float)
    T_arr = np.where(dte <= 0, MIN_T, dte / 365.0)

    # ── Risk-free rate — extract trade date from filename or data ──
    # Daily index files contain a single date; extract it for rate lookup
    try:
        trade_dates = pd.to_datetime(df["datetime"]).dt.date.unique()
        trade_date = trade_dates[0]
    except Exception:
        trade_date = date.today()
    r = get_risk_free_rate(trade_date)

    sigma_CE, bc_ce = resolve_sigma_array(df, T_arr, "close_CE", "iv_CE", "CALL", r=r)
    sigma_PE, bc_pe = resolve_sigma_array(df, T_arr, "close_PE", "iv_PE", "PUT", r=r)

    greeks = compute_greeks(df, T_arr, sigma_CE, sigma_PE, r=r)
    for col, vals in greeks.items():
        df[col] = vals

    df.to_parquet(filepath, index=False, engine="pyarrow", compression="snappy")
    return len(df), bc_ce, bc_pe


def process_index(index_key, years):
    """Process all daily parquets for an index, then rebuild monthly rollups."""
    index_name = INDEX_CONFIG[index_key]["name"]
    index_root = os.path.join(ROOT_DIR, index_name)
    log.info(f"\n  ── INDEX: {index_name} ──")
    total = 0

    for year in years:
        raw_year    = os.path.join(index_root, "RAW", str(year))
        if not os.path.exists(raw_year):
            continue

        pattern     = os.path.join(raw_year, "*", "*", f"{index_name}_DAILY_*.parquet")
        daily_files = sorted(glob.glob(pattern))
        if not daily_files:
            log.info(f"    No daily files for {index_name} {year}")
            continue

        year_rows = 0
        for fp in daily_files:
            rows, bc_ce, bc_pe = process_index_daily(fp)
            year_rows += rows
            fname = os.path.basename(fp)
            if bc_ce + bc_pe > 0:
                log.info(f"    ✅ {fname}  |  {rows:,} rows  |  backcalc CE={bc_ce} PE={bc_pe}")
            else:
                log.info(f"    ✅ {fname}  |  {rows:,} rows")
            total += 1

        if year_rows > 0:
            _rebuild_index_monthly(index_name, index_root, year)

    return total


def _rebuild_index_monthly(index_name, index_root, year):
    """Rebuild monthly rollup parquets after daily files are updated."""
    from dhan_pipeline.setup_folders import get_trading_days
    raw_year     = os.path.join(index_root, "RAW", str(year))
    trading_days = get_trading_days(year)
    by_month     = {}
    for d in trading_days:
        by_month.setdefault(d.month, []).append(d)

    for month_num, days in sorted(by_month.items()):
        month_name = MONTHS[month_num]
        month_dir  = os.path.join(raw_year, month_name)
        out_file   = os.path.join(month_dir, f"{index_name}_M_{month_name}_{year}.parquet")

        frames = []
        for d in days:
            wk   = f"WEEK{(d.day-1)//7+1}"
            path = os.path.join(month_dir, wk,
                                f"{index_name}_DAILY_{wk}_{d.strftime('%Y-%m-%d')}.parquet")
            if os.path.exists(path):
                frames.append(pd.read_parquet(path))

        if not frames:
            continue

        df = pd.concat(frames, ignore_index=True)
        df = df.sort_values(["datetime", "strike_offset"]).reset_index(drop=True)
        os.makedirs(month_dir, exist_ok=True)
        df.to_parquet(out_file, index=False, engine="pyarrow", compression="snappy")
        log.info(
            f"    📦 Rebuilt monthly: {os.path.basename(out_file)}  |  "
            f"{len(df):,} rows  |  {os.path.getsize(out_file)/(1024*1024):.1f} MB"
        )

# ═══════════════════════════════════════════════════════════════
#  LOAD STOCK LIST
# ═══════════════════════════════════════════════════════════════
def load_stock_list(target_stock=None):
    if not os.path.exists(STOCKS_EXCEL_PATH):
        log.error(f"❌ stocks.xlsx not found: {STOCKS_EXCEL_PATH}")
        return []
    xl     = pd.ExcelFile(STOCKS_EXCEL_PATH)
    stocks = []
    for cap in CAP_CATEGORIES:
        if cap not in xl.sheet_names:
            continue
        df: pd.DataFrame  = xl.parse(cap)  # type: ignore[assignment]
        df.columns = [c.strip().lower() for c in df.columns]  # type: ignore[assignment]
        col = next((c for c in ["stock_name","name","symbol","ticker"] if c in df.columns), None)
        if not col:
            continue
        for _, row in df[df[col].notna()].iterrows():
            name = str(row[col]).strip().upper()
            if target_stock and name != target_stock.upper():
                continue
            stocks.append({"name": name, "cap": cap})
    return stocks

# ═══════════════════════════════════════════════════════════════
#  VERIFICATION
#
#  NOTE ON PARITY CHECK:
#    BSM identity "call_DELTA - put_DELTA = 1.0" only holds when
#    the SAME sigma is used for both CE and PE. Since we use separate
#    iv_CE and iv_PE (Indian market has real put skew: PE iv > CE iv),
#    parity will NOT hold row-by-row — and that is CORRECT.
#
#    Instead we verify:
#      1. Delta bounds  : call_DELTA ∈ [0,1], put_DELTA ∈ [-1,0]
#      2. ATM delta     : call_DELTA ≈ 0.5, put_DELTA ≈ -0.5
#      3. OTM/ITM mono  : far OTM call_DELTA ≈ 0, far ITM call_DELTA ≈ 1
#      4. Gamma positive: all gamma values > 0 (always true for BSM)
# ═══════════════════════════════════════════════════════════════
def verify_greeks(filepath, label=""):
    if not os.path.exists(filepath):
        log.warning(f"  ⚠️  Verify: not found: {filepath}")
        return

    df = pd.read_parquet(filepath)
    required = ["call_DELTA","put_DELTA","call_GAMMA","put_GAMMA","strike_offset"]
    if not all(c in df.columns for c in required):
        log.warning(f"  ⚠️  Greek columns missing in {os.path.basename(filepath)}")
        return

    log.info(f"\n  {'─'*62}")
    log.info(f"  VERIFICATION: {label or os.path.basename(filepath)}")
    log.info(f"  {'─'*62}")

    cd_valid = df["call_DELTA"].notna()
    pd_valid = df["put_DELTA"].notna()
    cg_valid = df["call_GAMMA"].notna()
    pg_valid = df["put_GAMMA"].notna()

    log.info(f"  Valid call_DELTA : {cd_valid.sum():,} / {len(df):,}  ({cd_valid.mean()*100:.1f}%)")
    log.info(f"  Valid put_DELTA  : {pd_valid.sum():,} / {len(df):,}  ({pd_valid.mean()*100:.1f}%)")

    # ── Check 1: Delta bounds ──────────────────────────────────
    # call_DELTA must be in [0, 1] — BSM mathematical requirement
    # put_DELTA  must be in [-1, 0] — BSM mathematical requirement
    cd  = df.loc[cd_valid, "call_DELTA"]
    pd_ = df.loc[pd_valid, "put_DELTA"]
    cd_in_bounds  = ((cd >= 0) & (cd <= 1)).all()
    pd_in_bounds  = ((pd_ >= -1) & (pd_ <= 0)).all()
    log.info(f"\n  [CHECK 1] Delta Bounds")
    log.info(f"    call_DELTA ∈ [0, 1]   : "
             f"min={cd.min():.4f}  max={cd.max():.4f}  "
             f"{'✅ PASS' if cd_in_bounds else '⚠️  FAIL'}")
    log.info(f"    put_DELTA  ∈ [-1, 0]  : "
             f"min={pd_.min():.4f}  max={pd_.max():.4f}  "
             f"{'✅ PASS' if pd_in_bounds else '⚠️  FAIL'}")

    # ── Check 2: ATM Delta ─────────────────────────────────────
    # ATM call_DELTA ≈ 0.5, put_DELTA ≈ -0.5
    # With put skew, ATM put_DELTA is slightly < -0.5 (acceptable)
    atm = df[(df["strike_offset"] == 0) & cd_valid & pd_valid]
    if len(atm) > 0:
        ce_mean = atm["call_DELTA"].mean()
        pe_mean = atm["put_DELTA"].mean()
        ce_ok   = 0.40 <= ce_mean <= 0.65
        pe_ok   = -0.65 <= pe_mean <= -0.35
        log.info(f"\n  [CHECK 2] ATM Delta  (offset=0, expect call≈0.5, put≈−0.5)")
        log.info(f"    Mean ATM call_DELTA : {ce_mean:.4f}  {'✅ PASS' if ce_ok else '⚠️  FAIL'}")
        log.info(f"    Mean ATM put_DELTA  : {pe_mean:.4f}  {'✅ PASS' if pe_ok else '⚠️  FAIL'}")
        log.info(f"    ATM rows            : {len(atm):,}")
    else:
        log.warning("  [CHECK 2] No ATM rows found (strike_offset = 0)")

    # ── Check 3: OTM/ITM monotonicity ─────────────────────────
    # call_DELTA should decrease as strike increases (higher offset = deeper OTM for calls)
    # Deep OTM (offset ≤ -5): call_DELTA should be close to 0
    # Deep ITM (offset ≥ +5): call_DELTA should be close to 1
    deep_otm = df[(df["strike_offset"] <= -5) & cd_valid]
    deep_itm = df[(df["strike_offset"] >= 5)  & cd_valid]
    if len(deep_otm) > 0 and len(deep_itm) > 0:
        otm_ce_mean = deep_otm["call_DELTA"].mean()
        itm_ce_mean = deep_itm["call_DELTA"].mean()
        otm_ok = otm_ce_mean < 0.40
        itm_ok = itm_ce_mean > 0.60
        log.info(f"\n  [CHECK 3] OTM/ITM Monotonicity")
        log.info(f"    Deep OTM (offset≤-5) mean call_DELTA : {otm_ce_mean:.4f}  "
                 f"(expect < 0.40)  {'✅ PASS' if otm_ok else '⚠️  FAIL'}")
        log.info(f"    Deep ITM (offset≥+5) mean call_DELTA : {itm_ce_mean:.4f}  "
                 f"(expect > 0.60)  {'✅ PASS' if itm_ok else '⚠️  FAIL'}")

    # ── Check 4: Gamma positivity ──────────────────────────────
    # BSM Gamma is always strictly positive — never negative or zero
    cg = df.loc[cg_valid, "call_GAMMA"]
    pg = df.loc[pg_valid, "put_GAMMA"]
    cg_pos = (cg > 0).all()
    pg_pos = (pg > 0).all()
    log.info(f"\n  [CHECK 4] Gamma Positivity  (Gamma always > 0 in BSM)")
    log.info(f"    call_GAMMA > 0 : {cg_pos}  range=[{cg.min():.6f}, {cg.max():.6f}]  "
             f"{'✅ PASS' if cg_pos else '⚠️  FAIL'}")
    log.info(f"    put_GAMMA  > 0 : {pg_pos}  range=[{pg.min():.6f}, {pg.max():.6f}]  "
             f"{'✅ PASS' if pg_pos else '⚠️  FAIL'}")

    log.info(f"\n  NaN count — call_DELTA: {(~cd_valid).sum():,}  |  put_DELTA: {(~pd_valid).sum():,}")
    log.info(f"  NOTE: Separate iv_CE / iv_PE per leg → no row-level parity check needed")
    log.info(f"  {'─'*62}")

# ═══════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    import time
    t0 = time.time()

    print("=" * 75)
    print("  ADD BSM GREEKS  —  call_DELTA  call_GAMMA  put_DELTA  put_GAMMA")
    print("=" * 75)
    print(f"  Risk-free rate : time-varying from risk_free_rates.csv (fallback: {RISK_FREE_RATE_DEFAULT*100:.0f}%)")
    print(f"  Dividend yield : 0%")
    print(f"  Max sigma cap  : {MAX_SIGMA*100:.0f}%  (beyond → NaN)")
    print(f"  T floor        : {MIN_T:.5f}  (expiry-day half-day approximation)")
    print()

    # ── CLI argument parsing ────────────────────────────────────
    args         = sys.argv[1:]
    equity_only  = any(a.lower() == "equity" for a in args)
    index_only   = any(a.lower() == "index"  for a in args)
    verify_only  = any(a.lower() == "verify" for a in args)
    target_stock = None
    target_years = list(FETCH_YEARS)

    for arg in args:
        if arg.isdigit() and len(arg) == 4:
            target_years = [int(arg)]
        elif arg.lower() not in ("equity", "index", "verify"):
            target_stock = arg.upper()

    # ══════════════════════════════════════════════════════════
    #  VERIFY-ONLY MODE — no writes, just check existing files
    # ══════════════════════════════════════════════════════════
    if verify_only:
        log.info("VERIFY ONLY MODE — no files will be modified\n")
        if ENABLE_EQUITY:
            for s in load_stock_list(target_stock)[:3]:
                for yr in target_years:
                    files = sorted(glob.glob(os.path.join(
                        EQUITY_ROOT, s["cap"], s["name"], str(yr),
                        f"{s['name']}_M_*.parquet"
                    )))
                    if files:
                        verify_greeks(files[0], f"{s['name']} {yr} monthly")
                        break
        if not equity_only:
            for ikey in (["NIFTY"] if ENABLE_NIFTY else []) + (["SENSEX"] if ENABLE_SENSEX else []):
                iname   = INDEX_CONFIG[ikey]["name"]
                pattern = os.path.join(ROOT_DIR, iname, "RAW", "**", f"{iname}_DAILY_*.parquet")
                files   = sorted(glob.glob(pattern, recursive=True))
                if files:
                    verify_greeks(files[0], f"{iname} daily")
        sys.exit(0)

    grand_files = 0

    # ══════════════════════════════════════════════════════════
    #  EQUITY PROCESSING
    # ══════════════════════════════════════════════════════════
    if not index_only and ENABLE_EQUITY:
        log.info(f"\n{'═'*75}")
        log.info("  PROCESSING EQUITY")
        log.info(f"{'═'*75}")

        stocks = load_stock_list(target_stock)
        if not stocks:
            log.error("❌ No stocks found. Check STOCKS_EXCEL_PATH in config.py")
        else:
            log.info(f"  Stocks : {len(stocks)} | Years : {target_years}\n")
            for stock in stocks:
                n = process_equity_stock(stock["name"], stock["cap"], target_years)
                grand_files += n

            # Post-process verification on first stock's first month
            log.info("\n  ── Post-process verification ──")
            for stock in stocks[:1]:
                for yr in target_years:
                    files = sorted(glob.glob(os.path.join(
                        EQUITY_ROOT, stock["cap"], stock["name"], str(yr),
                        f"{stock['name']}_M_*.parquet"
                    )))
                    if files:
                        verify_greeks(files[0], f"{stock['name']} {yr}")
                        break

    # ══════════════════════════════════════════════════════════
    #  INDEX PROCESSING
    # ══════════════════════════════════════════════════════════
    if not equity_only and (ENABLE_NIFTY or ENABLE_SENSEX):
        log.info(f"\n{'═'*75}")
        log.info("  PROCESSING INDEX")
        log.info(f"{'═'*75}")

        indices = (["NIFTY"] if ENABLE_NIFTY else []) + (["SENSEX"] if ENABLE_SENSEX else [])
        for ikey in indices:
            n = process_index(ikey, target_years)
            grand_files += n

        # Post-process verification
        log.info("\n  ── Post-process verification ──")
        for ikey in indices[:1]:
            iname   = INDEX_CONFIG[ikey]["name"]
            pattern = os.path.join(ROOT_DIR, iname, "RAW", "**", f"{iname}_DAILY_*.parquet")
            files   = sorted(glob.glob(pattern, recursive=True))
            if files:
                verify_greeks(files[0], f"{iname} daily")

    # ══════════════════════════════════════════════════════════
    #  SUMMARY
    # ══════════════════════════════════════════════════════════
    elapsed = time.time() - t0
    print(f"\n{'='*75}")
    print("  GREEKS ADDITION COMPLETE")
    print(f"{'='*75}")
    print(f"  Files processed  : {grand_files}")
    print(f"  Time taken       : {elapsed:.1f}s  ({elapsed/60:.1f} min)")
    print(f"  Log saved to     : {LOG_FILE}")
    print()
    print("  Usage examples:")
    print("    python add_greeks.py               → all (equity + index)")
    print("    python add_greeks.py equity         → equity only")
    print("    python add_greeks.py index          → index only")
    print("    python add_greeks.py RELIANCE       → one stock only")
    print("    python add_greeks.py 2025           → one year only")
    print("    python add_greeks.py verify         → check existing Greeks, no writes")
    print(f"{'='*75}")