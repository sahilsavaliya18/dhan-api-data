# ============================================================
#  diagnose_futures.py
#  Run this FIRST to find correct security IDs for futures
#  and confirm what data Dhan API can actually return.
#
#  Usage:
#    python diagnose_futures.py          → full diagnostic
#    python diagnose_futures.py NIFTY    → NIFTY only
#    python diagnose_futures.py RELIANCE → one stock only
# ============================================================

import os
import sys
import io
import requests
import pandas as pd
from datetime import date, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from dhan_pipeline.config import ROOT_DIR, HEADERS, SECURITY_MASTER_URL
from dhan_pipeline.setup_folders import get_trading_days

INTRADAY_URL         = "https://api.dhan.co/v2/charts/intraday"
SECURITY_MASTER_FILE = os.path.join(ROOT_DIR, "dhan_security_master.csv")


# ═══════════════════════════════════════════════════════════════
#  STEP 1 — Download Security Master
# ═══════════════════════════════════════════════════════════════
def get_security_master():
    if os.path.exists(SECURITY_MASTER_FILE):
        print(f"  📂 Loading cached security master...")
        df = pd.read_csv(SECURITY_MASTER_FILE, low_memory=False)
    else:
        print(f"  📥 Downloading security master from Dhan...")
        resp = requests.get(SECURITY_MASTER_URL, timeout=60)
        resp.raise_for_status()
        with open(SECURITY_MASTER_FILE, "wb") as f:
            f.write(resp.content)
        df = pd.read_csv(io.StringIO(resp.text), low_memory=False)
    print(f"  ✅ Loaded {len(df):,} rows | Columns: {list(df.columns[:8])}")
    return df


# ═══════════════════════════════════════════════════════════════
#  STEP 2 — Find FUTIDX / FUTSTK entries in security master
# ═══════════════════════════════════════════════════════════════
def find_futures_contracts(sm, symbol, instrument="FUTIDX"):
    """
    Search security master for futures contracts of a symbol.
    instrument : "FUTIDX" for index, "FUTSTK" for equity
    """
    # Normalize column names (security master columns may vary slightly)
    sm.columns = [c.strip() for c in sm.columns]

    # Find the instrument column
    inst_col  = next((c for c in sm.columns if "INSTRUMENT" in c.upper()), None)
    sym_col   = next((c for c in sm.columns if "TRADING_SYMBOL" in c.upper() or
                      "SYMBOL" in c.upper()), None)
    sid_col   = next((c for c in sm.columns if "SECURITY_ID" in c.upper() or
                      "SMST_SECURITY" in c.upper()), None)
    expiry_col= next((c for c in sm.columns if "EXPIRY" in c.upper()), None)
    exch_col  = next((c for c in sm.columns if "EXCH_ID" in c.upper() or
                      "EXCHANGE" in c.upper()), None)

    print(f"\n  Security master columns detected:")
    print(f"    instrument : {inst_col}")
    print(f"    symbol     : {sym_col}")
    print(f"    security_id: {sid_col}")
    print(f"    expiry     : {expiry_col}")
    print(f"    exchange   : {exch_col}")

    if not all([inst_col, sym_col, sid_col]):
        print("  ❌ Could not find required columns in security master")
        print(f"     All columns: {list(sm.columns)}")
        return pd.DataFrame()

    # Filter for the instrument
    mask = sm[inst_col].astype(str).str.strip().str.upper() == instrument.upper()
    df   = sm[mask].copy()

    # Filter for symbol (match trading symbol containing the symbol name)
    sym_mask = df[sym_col].astype(str).str.strip().str.upper() == symbol.upper()
    df = df[sym_mask]

    if df.empty:
        # Try contains match for index futures (NIFTY → NIFTY25MAYFUT etc.)
        sym_mask2 = df[sym_col].astype(str).str.upper().str.contains(
            symbol.upper(), na=False)
        df = sm[mask & sym_mask2].copy()

    # Filter for NSE only (for equity futures; index futures may differ)
    if exch_col and not df.empty:
        nse_mask = df[exch_col].astype(str).str.upper().str.contains("NSE", na=False)
        df_nse   = df[nse_mask]
        if not df_nse.empty:
            df = df_nse

    # Keep relevant columns
    keep_cols = [c for c in [inst_col, sym_col, sid_col, expiry_col, exch_col]
                 if c is not None and c in df.columns]
    return df[keep_cols].reset_index(drop=True)


# ═══════════════════════════════════════════════════════════════
#  STEP 3 — Test API with a given security_id
# ═══════════════════════════════════════════════════════════════
def test_api(security_id, exchange_segment, instrument, interval, label=""):
    """Test one security_id on the last 5 trading days."""
    td       = get_trading_days(2026)
    test_end = td[-1] if td else date(2026, 4, 29)
    test_sta = td[-5] if len(td) >= 5 else td[0]

    payload = {
        "securityId":      str(security_id),
        "exchangeSegment": exchange_segment,
        "instrument":      instrument,
        "interval":        str(interval),
        "oi":              True,
        "fromDate":        test_sta.strftime("%Y-%m-%d") + " 09:00:00",
        "toDate":          test_end.strftime("%Y-%m-%d") + " 15:30:00",
    }

    try:
        resp = requests.post(INTRADAY_URL, headers=HEADERS, json=payload, timeout=15)
        if resp.status_code == 200:
            data = resp.json()
            if "open" in data and data["open"]:
                bars = len(data["open"])
                return True, bars, None
            else:
                return False, 0, f"Empty response: {str(data)[:200]}"
        else:
            return False, 0, f"HTTP {resp.status_code}: {resp.text[:200]}"
    except Exception as e:
        return False, 0, str(e)


# ═══════════════════════════════════════════════════════════════
#  STEP 4 — Check synthetic_future availability in options
# ═══════════════════════════════════════════════════════════════
def check_synthetic_availability(symbol, is_index=True):
    """
    Check how many years/months have synthetic_future in options parquets.
    This is the fallback source for historical years where API can't reach.
    """
    from config import INDEX_CONFIG, FETCH_YEARS

    if is_index:
        idx_name = INDEX_CONFIG.get(symbol, {}).get("name", symbol)
        found = []
        for year in FETCH_YEARS:
            pattern = os.path.join(ROOT_DIR, idx_name, "RAW", str(year),
                                   "*", f"{idx_name}_M_*.parquet")
            import glob
            files = glob.glob(pattern)
            for f in files[:1]:  # check first file of each year
                try:
                    df = pd.read_parquet(f, columns=["synthetic_future"])
                    valid = df["synthetic_future"].notna().sum()
                    if valid > 0:
                        found.append(f"{year} ✅ ({valid:,} valid synthetic_future bars)")
                    else:
                        found.append(f"{year} ⚠️  synthetic_future all NaN")
                except Exception as e:
                    found.append(f"{year} ❌ error: {e}")
        return found
    else:
        # Equity
        EQUITY_ROOT = os.path.join(ROOT_DIR, "EQUITY")
        found = []
        for cap in ["LARGE_CAP", "MID_CAP", "SMALL_CAP"]:
            year_dirs = []
            stock_dir = os.path.join(EQUITY_ROOT, cap, symbol.upper())
            if os.path.exists(stock_dir):
                for year in FETCH_YEARS:
                    import glob
                    files = glob.glob(os.path.join(stock_dir, str(year),
                                                   f"{symbol.upper()}_M_*.parquet"))
                    for f in files[:1]:
                        try:
                            df = pd.read_parquet(f, columns=["synthetic_future"])
                            valid = df["synthetic_future"].notna().sum()
                            found.append(f"{year} ✅ ({valid:,} valid bars in {cap})")
                        except Exception as e:
                            found.append(f"{year} ❌ error: {e}")
        return found


# ═══════════════════════════════════════════════════════════════
#  MAIN
# ═══════════════════════════════════════════════════════════════
if __name__ == "__main__":
    args         = sys.argv[1:]
    target       = args[0].upper() if args else None

    print("=" * 70)
    print("  FUTURES DIAGNOSTICS — Finding correct security IDs")
    print("=" * 70)

    sm = get_security_master()

    # ── Diagnose index futures ─────────────────────────────────
    print(f"\n{'─'*70}")
    print("  STEP 1: Searching security master for FUTIDX contracts")
    print(f"{'─'*70}")

    for idx in (["NIFTY"] if not target or target == "NIFTY" else
                ["SENSEX"] if target == "SENSEX" else []):
        pass

    indices = ["NIFTY", "SENSEX"]
    if target and target in ["NIFTY", "SENSEX"]:
        indices = [target]
    elif target:
        indices = []   # user gave a stock name, not index

    for idx in indices:
        print(f"\n  [{idx} FUTIDX]")
        contracts = find_futures_contracts(sm, idx, "FUTIDX")
        if contracts.empty:
            print(f"  ⚠️  No FUTIDX contracts found for {idx} in security master")
            print(f"      → Only synthetic_future (from options) available for historical")
        else:
            print(f"  Found {len(contracts)} contracts:")
            print(contracts.to_string(index=False))

            # Test each contract's security_id
            print(f"\n  Testing API with each security_id...")
            sid_col = contracts.columns[2]  # security_id column
            exch    = "NSE_FNO"
            for _, row in contracts.head(3).iterrows():
                sid   = str(row[sid_col])
                label = f"{idx} sid={sid}"
                ok, bars, err = test_api(sid, exch, "FUTIDX", "1", label)
                if ok:
                    print(f"  ✅ security_id={sid} → {bars} bars returned ← USE THIS")
                else:
                    print(f"  ❌ security_id={sid} → {err}")

        # Check synthetic availability in existing options parquets
        print(f"\n  [Synthetic Future availability in {idx} options parquets]")
        synth = check_synthetic_availability(idx, is_index=True)
        for s in synth:
            print(f"    {s}")

    # ── Diagnose equity futures ────────────────────────────────
    if not indices or (target and target not in ["NIFTY", "SENSEX"]):
        stocks = [target] if target else []
        if not stocks:
            # Try to read first large cap stock
            from config import STOCKS_EXCEL_PATH
            if os.path.exists(STOCKS_EXCEL_PATH):
                xl  = pd.ExcelFile(STOCKS_EXCEL_PATH)
                if "LARGE_CAP" in xl.sheet_names:
                    df_xl = xl.parse("LARGE_CAP")
                    df_xl.columns = [c.strip().lower() for c in df_xl.columns]
                    col   = next((c for c in ["stock_name","name","symbol"] if c in df_xl.columns), None)
                    if col:
                        stocks = [str(df_xl[col].dropna().iloc[0]).strip().upper()]

        print(f"\n{'─'*70}")
        print("  STEP 2: Searching security master for FUTSTK contracts")
        print(f"{'─'*70}")

        for stock in stocks:
            print(f"\n  [{stock} FUTSTK]")
            contracts = find_futures_contracts(sm, stock, "FUTSTK")
            if contracts.empty:
                print(f"  ⚠️  No FUTSTK contracts found for {stock} in security master")
            else:
                print(f"  Found {len(contracts)} contracts:")
                print(contracts.to_string(index=False))

                sid_col = contracts.columns[2]
                for _, row in contracts.head(3).iterrows():
                    sid   = str(row[sid_col])
                    ok, bars, err = test_api(sid, "NSE_FNO", "FUTSTK", "5",
                                            f"{stock} sid={sid}")
                    if ok:
                        print(f"  ✅ security_id={sid} → {bars} bars returned ← USE THIS")
                    else:
                        print(f"  ❌ security_id={sid} → {err}")

            # Synthetic availability
            print(f"\n  [Synthetic Future availability in {stock} options parquets]")
            synth = check_synthetic_availability(stock, is_index=False)
            for s in synth:
                print(f"    {s}")

    print(f"\n{'='*70}")
    print("  DIAGNOSIS SUMMARY")
    print(f"{'='*70}")
    print("""
  What the results mean:
  ─────────────────────
  ✅ security_id=XXXXX → N bars : This ID works for ACTIVE contracts.
     → Add this to FUTURES_CONFIG in config.py as 'security_id'.
     → Fetch will work for recent dates (current + next expiry).

  ⚠️  No contracts found / ❌ Empty response for all IDs:
     → Expired contracts not in security master.
     → Historical data (2021–2024) must come from synthetic_future.
     → synthetic_future is already computed in your options parquets!
     → fetch_futures.py will build historical files from those.

  Next steps:
  ───────────
  1. Note the working security_id(s) shown above (✅ rows)
  2. Update FUTURES_CONFIG in config.py with correct security_ids
  3. Run: python fetch_futures.py
  """)