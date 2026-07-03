# ============================================================
#  fetch_data.py
#  Fetches NIFTY / SENSEX weekly options data (ATM ±10 strikes)
#  Daily files saved directly in WEEK folder with time tracking
# ============================================================

import os
import sys
import time
import requests
import pandas as pd
import numpy as np
from datetime import date, timedelta
from itertools import groupby
from dhan_pipeline.config import (
    ROOT_DIR, INDEX_CONFIG, ENABLE_NIFTY, ENABLE_SENSEX,
    FETCH_MODE, FETCH_YEARS, FETCH_START, FETCH_END,
    STRIKE_OFFSETS, INTERVAL, HEADERS,
    MAX_RETRIES, RETRY_DELAY, REQUEST_DELAY
)

from dhan_pipeline.shared_utils import MONTHS

def get_week_label(dt):
    week_num = (dt.day - 1) // 7 + 1
    return f"WEEK{week_num}"

def get_index_root(index_key):
    return os.path.join(ROOT_DIR, INDEX_CONFIG[index_key]["name"])

def get_daily_filename(index_key, week_label, date_str):
    idx_name = INDEX_CONFIG[index_key]["name"]
    return f"{idx_name}_DAILY_{week_label}_{date_str}.parquet"

# ── HELPER: Find nearest weekly expiry date ─────────────────
def get_weekly_expiry_date(trade_date, index_key):
    cfg = INDEX_CONFIG[index_key]
    rules = cfg["expiry_rules"]
    weekly_day = None
    for rule in rules:
        from_d = date.fromisoformat(rule["from_date"])
        to_d = date.fromisoformat(rule["to_date"])
        if from_d <= trade_date <= to_d:
            weekly_day = rule["weekly_day"]
            break
    if weekly_day is None:
        return trade_date + timedelta(days=7)

    days_ahead = (weekly_day - trade_date.weekday()) % 7
    if days_ahead == 0:
        days_ahead = 7
    return trade_date + timedelta(days=days_ahead)

# ── API CALL WITH RETRY ─────────────────────────────────────
def fetch_with_retry(url, payload, label):
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.post(url, headers=HEADERS, json=payload, timeout=30)
            if resp.status_code == 200:
                return resp.json()
            elif resp.status_code == 401:
                print(f"      🔑 [{label}] Token expired!")
                return None
            else:
                print(f"      ⚠️  [{label}] HTTP {resp.status_code}")
        except Exception as e:
            print(f"      ⚠️  [{label}] Error: {e}")

        if attempt < MAX_RETRIES:
            time.sleep(RETRY_DELAY)
    return None

# ── PARSE TIMESTAMPS ────────────────────────────────────────
def parse_timestamps(ts_list):
    ts = pd.to_numeric(pd.Series(ts_list), errors="coerce")
    if ts.dropna().max() > 1e10:  # type: ignore[operator]
        dt = pd.to_datetime(ts, unit="ms", utc=True)  # type: ignore[call-overload]
    else:
        dt = pd.to_datetime(ts, unit="s", utc=True)  # type: ignore[call-overload]
    return dt.dt.tz_convert("Asia/Kolkata").dt.strftime("%Y-%m-%d %H:%M:%S")

# ── BUILD DATAFRAME ─────────────────────────────────────────
def build_df(data_dict, option_type, offset, expiry_date, index_key):
    if not data_dict or "timestamp" not in data_dict or len(data_dict["timestamp"]) == 0:
        return None

    n = len(data_dict["timestamp"])
    
    spot_series = pd.Series(data_dict.get("spot", [np.nan] * n))
    strike_gap = INDEX_CONFIG[index_key]["strike_gap"]
    
    # Calculate atm_strike dynamically per row
    atm_strike_series = (spot_series / strike_gap).round() * strike_gap
    strike_series = atm_strike_series + (offset * strike_gap)

    df = pd.DataFrame({
        "datetime": parse_timestamps(data_dict["timestamp"]),
        "spot": spot_series,
        "strike": strike_series,
        "option_type": option_type,
        "open": data_dict.get("open", [np.nan] * n),
        "high": data_dict.get("high", [np.nan] * n),
        "low": data_dict.get("low", [np.nan] * n),
        "close": data_dict.get("close", [np.nan] * n),
        "volume": data_dict.get("volume", [0] * n),
        "iv": data_dict.get("iv", [np.nan] * n),
        "oi": data_dict.get("oi", [0] * n),
    })

    df["datetime_dt"] = pd.to_datetime(df["datetime"])
    df["days_to_expiry"] = (pd.to_datetime(expiry_date) - df["datetime_dt"]).dt.days
    df["atm_strike"] = atm_strike_series
    df["strike_offset"] = offset
    df.drop(columns=["datetime_dt"], inplace=True)
    return df

# ── FETCH ONE FULL DAY ──────────────────────────────────────
def fetch_day(trade_date, index_key):
    day_start_time = time.time()          # ← Time tracking for this day

    date_str = trade_date.strftime("%Y-%m-%d")
    week_label = get_week_label(trade_date)
    index_name = INDEX_CONFIG[index_key]["name"]

    raw_path = os.path.join(get_index_root(index_key), "RAW", str(trade_date.year),
                            MONTHS[trade_date.month], week_label)

    daily_file = os.path.join(raw_path, get_daily_filename(index_key, week_label, date_str))

    if os.path.exists(daily_file):
        print(f"  ⏭️  {date_str} — already exists, skipping.")
        return "skipped", 0.0

    print(f"\n  📅 [{index_name}] Fetching {date_str} ...")

    all_frames = []
    expiry_date = get_weekly_expiry_date(trade_date, index_key).strftime("%Y-%m-%d")

    # Step 1: Fetch ATM
    base_payload = {
        "exchangeSegment": INDEX_CONFIG[index_key]["exchange_segment"],
        "interval": INTERVAL,
        "securityId": INDEX_CONFIG[index_key]["security_id"],
        "instrument": INDEX_CONFIG[index_key]["instrument"],
        "expiryFlag": "WEEK",
        "expiryCode": 1,
        "strike": "ATM",
        "requiredData": ["open", "high", "low", "close", "volume", "iv", "oi", "spot"],
        "fromDate": date_str,
        "toDate": date_str,
    }

    resp_atm = fetch_with_retry("https://api.dhan.co/v2/charts/rollingoption",
                                {**base_payload, "drvOptionType": "CALL"}, f"{date_str} ATM-CE")

    if not resp_atm or "data" not in resp_atm:
        print(f"    ❌ Failed to get ATM for {date_str}")
        return "failed", time.time() - day_start_time

    try:
        spot_price = float(resp_atm["data"]["ce"].get("spot", [0])[0])
        atm_strike = round(spot_price / INDEX_CONFIG[index_key]["strike_gap"]) * INDEX_CONFIG[index_key]["strike_gap"]
        print(f"    📌 Spot: {spot_price:.1f} | ATM: {atm_strike} | Expiry: {expiry_date}")
    except Exception as e:
        print(f"    ❌ Error parsing ATM: {e}")
        return "failed", time.time() - day_start_time

    # Step 2: Fetch all 21 strikes
    url = "https://api.dhan.co/v2/charts/rollingoption"
    for offset in STRIKE_OFFSETS:
        strike_key = "ATM" if offset == 0 else f"ATM{offset:+d}"

        for opt_type in ["CALL", "PUT"]:
            label = f"{date_str} {strike_key} {opt_type[:2]}"
            t_start = time.time()

            payload = {**base_payload, "strike": strike_key, "drvOptionType": opt_type}
            resp = fetch_with_retry(url, payload, label)
            elapsed = time.time() - t_start

            if not resp or "data" not in resp:
                continue

            key = "ce" if opt_type == "CALL" else "pe"
            data = resp["data"].get(key, {})
            df = build_df(data, opt_type, offset, expiry_date, index_key)

            if df is not None and not df.empty:
                all_frames.append(df)

            time.sleep(REQUEST_DELAY)

    if not all_frames:
        print(f"    ❌ No data collected for {date_str}")
        return "failed", time.time() - day_start_time

    # Combine CE + PE
    combined_long = pd.concat(all_frames, ignore_index=True)

    ce_df = combined_long[combined_long["option_type"] == "CALL"].copy()
    pe_df = combined_long[combined_long["option_type"] == "PUT"].copy()

    ce_df = ce_df.rename(columns=lambda x: x + "_CE" if x in ["open","high","low","close","volume","iv","oi"] else x)  # type: ignore[call-overload]
    pe_df = pe_df.rename(columns=lambda x: x + "_PE" if x in ["open","high","low","close","volume","iv","oi"] else x)  # type: ignore[call-overload]

    combined = pd.merge(
        ce_df.drop(columns=["option_type"]),
        pe_df.drop(columns=["option_type", "spot"]),
        on=["datetime", "strike", "atm_strike", "strike_offset", "days_to_expiry"],
        how="outer"   # FIXED: was "inner", silently dropped strikes where only CE or PE had data
    )

    # Fill missing side columns with NaN/0 — honest representation of illiquid strikes
    for col in ["open_CE","high_CE","low_CE","close_CE","volume_CE","iv_CE","oi_CE"]:
        if col not in combined.columns:
            combined[col] = np.nan
    for col in ["open_PE","high_PE","low_PE","close_PE","volume_PE","iv_PE","oi_PE"]:
        if col not in combined.columns:
            combined[col] = np.nan

    # spot may be NaN on PE-only rows — forward fill within same strike
    if "spot" in combined.columns:
        combined["spot"] = combined.groupby("strike")["spot"].transform(
            lambda x: x.ffill().bfill()
        )

    # Data availability flag — use this in backtests to filter rows
    #   "BOTH"    → CE and PE both present  → safe for all dual-leg strategies
    #   "CE_ONLY" → only CE has data        → PE was illiquid or not listed by NSE
    #   "PE_ONLY" → only PE has data        → CE was illiquid or not listed by NSE
    combined["data_availability"] = "BOTH"
    combined.loc[combined["close_CE"].isna(), "data_availability"] = "PE_ONLY"
    combined.loc[combined["close_PE"].isna(), "data_availability"] = "CE_ONLY"

    combined["pcr"] = np.where(combined["oi_CE"] > 0, combined["oi_PE"] / combined["oi_CE"], np.nan)
    combined["synthetic_future"] = combined["close_CE"] - combined["close_PE"] + combined["strike"]
    combined = combined.sort_values(["datetime", "strike_offset"]).reset_index(drop=True)

    # Save file
    os.makedirs(raw_path, exist_ok=True)
    combined.to_parquet(daily_file, index=False, engine="pyarrow", compression="snappy")

    day_time_taken = time.time() - day_start_time
    print(f"    ✅ Saved {len(combined):,} rows → {os.path.basename(daily_file)}")
    print(f"    ⏱️  Day completed in {day_time_taken:.1f} seconds")

    return "success", day_time_taken

# ── MAIN ────────────────────────────────────────────────────
if __name__ == "__main__":
    start_time_total = time.time()        # Global timer

    print("=" * 80)
    print("  DHAN OPTIONS DATA FETCHER — NIFTY & SENSEX (with time tracking)")
    print("=" * 80)

    years_to_fetch = FETCH_YEARS
    if FETCH_MODE == "date_range":
        start_d = date.fromisoformat(FETCH_START)
        end_d = date.fromisoformat(FETCH_END)
        years_to_fetch = list(range(start_d.year, end_d.year + 1))

    indices = []
    if ENABLE_NIFTY: indices.append("NIFTY")
    if ENABLE_SENSEX: indices.append("SENSEX")

    if not indices:
        print("❌ No index enabled!")
        sys.exit(1)

    grand_stats = {"success": 0, "failed": 0, "skipped": 0, "total_time": 0.0}

    # ── today guard: never attempt to fetch future trading days ──
    today = date.today()

    for index_key in indices:
        index_start  = time.time()
        index_stats  = {"success": 0, "failed": 0, "skipped": 0, "time": 0.0}

        print(f"\n{'#'*80}")
        print(f"#  FETCHING {INDEX_CONFIG[index_key]['name']}")
        print(f"{'#'*80}")

        # ── BUG FIX: loop over EACH year separately ───────────
        # Original code loaded only years_to_fetch[0] calendar,
        # so 2022–2026 were never iterated. Now each year gets
        # its own calendar loaded and its own trading days iterated.
        for year in years_to_fetch:
            cal_path = os.path.join(
                get_index_root(index_key), "METADATA",
                f"trading_days_{year}.csv"
            )
            if not os.path.exists(cal_path):
                print(f"  ⚠️  Calendar missing for {index_key} {year}. "
                      f"Run setup_folders.py first — skipping {year}.")
                continue

            cal          = pd.read_csv(cal_path)
            trading_days = [date.fromisoformat(d) for d in cal["date"]]

            # Filter to date_range if that mode is active
            if FETCH_MODE == "date_range":
                trading_days = [
                    d for d in trading_days
                    if date.fromisoformat(FETCH_START) <= d <= date.fromisoformat(FETCH_END)
                ]

            # Never fetch future dates — API has no data for them
            trading_days = [d for d in trading_days if d <= today]

            if not trading_days:
                print(f"  ⏭️  {index_key} {year}: no past trading days to fetch")
                continue

            print(f"\n  {'─'*70}")
            print(f"  {index_key} {year} | {len(trading_days)} trading days")
            print(f"  {'─'*70}")

            for month_num, month_days_iter in groupby(trading_days, key=lambda d: d.month):
                month_days = list(month_days_iter)
                month_name = MONTHS[month_num]
                month_start = time.time()

                print(f"\n  === {month_name} {year} ({len(month_days)} days) ===")

                for i, d in enumerate(month_days, 1):
                    print(f"  [{i:2d}/{len(month_days)}] ", end="")
                    status, day_time = fetch_day(d, index_key)
                    index_stats[status] = index_stats.get(status, 0) + 1
                    index_stats["time"] += day_time

                month_time = time.time() - month_start
                print(f"  📊 {month_name} {year} finished in {month_time:.1f} seconds")

        total_index_time = time.time() - index_start
        print(f"\n  ✅ {INDEX_CONFIG[index_key]['name']} completed in {total_index_time:.1f} seconds")
        print(f"     Success: {index_stats['success']} | Skipped: {index_stats['skipped']} | Failed: {index_stats['failed']}")

        # Add to grand total
        for k in ["success", "failed", "skipped"]:
            grand_stats[k] += index_stats[k]
        grand_stats["total_time"] += index_stats["time"]

    # Final Summary
    total_time = time.time() - start_time_total
    print("\n" + "="*80)
    print("  OVERALL FETCH SUMMARY")
    print("="*80)
    print(f"  Total Days Processed : {grand_stats['success'] + grand_stats['skipped'] + grand_stats['failed']}")
    print(f"  ✅ Success           : {grand_stats['success']}")
    print(f"  ⏭️  Skipped           : {grand_stats['skipped']}")
    print(f"  ❌ Failed            : {grand_stats['failed']}")
    print(f"  ⏱️  Total Time Taken  : {total_time:.1f} seconds ({total_time/60:.1f} minutes)")
    print("="*80)
    print("\nNext step: Build monthly and weekly rollups.\n")   