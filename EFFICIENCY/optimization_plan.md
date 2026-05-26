# Pipeline Optimization Master Plan

Detailed per-file analysis of all 8 pipeline scripts. Each file is audited for 6 optimization categories with estimated impact.

---

## Impact Legend

| Symbol | Meaning | Estimated Speedup |
|---|---|---|
| 🔴 | High impact — do this first | 30-70% faster |
| 🟡 | Medium impact — worth doing | 10-30% faster |
| 🟢 | Low impact — nice to have | 1-10% faster |
| ⚪ | Not applicable or already optimized | 0% |

---

## File 1: `fetch_index.py` (330 lines)

**What it does:** Fetches NIFTY/SENSEX daily options data from Dhan API (21 strikes × 2 sides per day).

**Current bottleneck:** Network I/O (42 API calls per trading day × 0.5s delay = ~21 seconds minimum per day)

### Optimization Opportunities

| Category | Finding | Impact |
|---|---|---|
| **Vectorize** | `build_df()` (L87-111): Creates `datetime_dt` column just to compute `days_to_expiry`, then drops it. Could compute inline. | 🟢 |
| **Minimize I/O** | `pd.read_csv(cal_path)` at L273 — reads same calendar file once per index per year. Already efficient. | ⚪ |
| **Minimize I/O** | `os.path.exists(daily_file)` skip check (L126) — fine, single syscall. | ⚪ |
| **Data Structures** | `all_frames` is a list of DataFrames later `pd.concat`'d. Could pre-allocate, but API response size is unknown. | ⚪ |
| **Caching** | Calendar CSV is read fresh per year — could cache in a dict. Minor since it's only 2 indices × 6 years. | 🟢 |
| **Globals** | `INDEX_CONFIG`, `MONTHS`, `INTERVAL` — read-only dicts, no speed concern. | ⚪ |
| **C++/Cython** | ❌ **Not useful.** 99% of time is spent waiting for API responses (`requests.post`). CPU work is trivial. | ⚪ |

> [!NOTE]
> **This file cannot be meaningfully optimized.** The API rate limit (`REQUEST_DELAY = 0.5s`) is the hard floor. Making Python faster doesn't help — the bottleneck is Dhan's server response time.

---

## File 2: `fetch_equity.py` (843 lines)

**What it does:** Fetches equity options data. Similar to `fetch_index.py` but with rate limiting, state management, and parallel workers.

**Current bottleneck:** Same — network I/O. 42 API calls per stock per day.

### Optimization Opportunities

| Category | Finding | Impact |
|---|---|---|
| **Vectorize** | `build_df()` (L329-351) — same pattern as fetch_index. `datetime_dt` created and dropped. | 🟢 |
| **Minimize I/O** | `load_equity_stocks()` (L220-271) — iterates Excel with `iterrows()` (L245). Could use `to_dict('records')` instead. | 🟢 |
| **Minimize I/O** | `merge_monthly()` (L567-597) — reads ALL temp parquets into memory, concats, writes back. For months with 22 trading days × ~10K rows each, this is ~220K rows. Already reasonable. | ⚪ |
| **Data Structures** | `temp_done` at L621 — ✅ already a `set`. Good. | ⚪ |
| **Data Structures** | `fetched_offsets` at L507 — ✅ already a `set`. Good. | ⚪ |
| **Caching** | `_security_master_cache` (L175) — ✅ already cached globally. Good. | ⚪ |
| **Caching** | `get_trading_days(year)` called at L680 — called once per stock per year. If 50 stocks × 6 years = 300 calls. **Should be cached.** | 🟡 |
| **Globals** | `RATE` limiter is a global with thread lock — necessary for thread safety. | ⚪ |
| **C++/Cython** | ❌ **Not useful.** Network-bound. | ⚪ |

> [!IMPORTANT]
> **Key optimization: `PARALLEL_WORKERS = 1` in config.py.** This is currently set to 1 (sequential). Since each API call waits 0.5s, running 3-4 workers in parallel would give a **3-4× speedup** with no code changes — just change this value. This is the single biggest win across the entire pipeline.

---

## File 3: `build_rollups.py` (329 lines)

**What it does:** Merges daily parquets → monthly, weekly, yearly rollups.

**Current bottleneck:** Disk I/O (reading many parquet files) + `pd.concat` + sorting.

### Optimization Opportunities

| Category | Finding | Impact |
|---|---|---|
| **Vectorize** | `sort_values(["datetime","strike_offset"])` after concat — already vectorized by pandas. | ⚪ |
| **Minimize I/O** | 🔴 `build_monthly()` L116-121: reads each daily parquet with `pd.read_parquet()` one at a time in a loop. **Could use `pd.read_parquet()` with glob pattern or DuckDB** to read all files at once. | 🔴 |
| **Minimize I/O** | 🔴 `build_weekly()` L164-168: same issue — reads daily files in a list comprehension. | 🔴 |
| **Minimize I/O** | 🔴 `build_equity_yearly()` L233-238: reads 12 monthly files sequentially. | 🟡 |
| **Minimize I/O** | `_has_greek_cols()` L68-77 — ✅ already uses schema-only read. | ⚪ |
| **Minimize I/O** | `os.path.exists()` calls (L110, 120, 150, etc.) — one per file, unavoidable. | ⚪ |
| **Data Structures** | `by_month` dict at L98-100 — ✅ already a dict with `setdefault`. | ⚪ |
| **Caching** | `load_equity_stock_list()` (L187-204) — reads `STOCKS.xlsx` every time. Called once per year per run. Could cache. | 🟢 |
| **Caching** | `load_calendar()` (L83-89) — reads CSV each time. Called once per index per year. Minor. | 🟢 |
| **Globals** | `MONTHS`, `CAP_CATEGORIES` — read-only, fine. | ⚪ |
| **C++/Cython** | ❌ **Not useful.** The `pd.concat + sort_values` is already C-level in pandas. Reading parquet files is I/O bound. | ⚪ |

> [!TIP]
> **Best optimization: Use PyArrow `pq.ParquetDataset` or DuckDB to read multiple files at once** instead of looping with `pd.read_parquet()`. PyArrow can read a directory of parquets in a single call with parallel I/O, which is 2-5× faster than sequential reads.
>
> ```python
> # Instead of:
> frames = [pd.read_parquet(f) for f in files]
> df = pd.concat(frames)
> 
> # Use:
> import pyarrow.parquet as pq
> table = pq.read_table(files)  # reads all at once with parallel I/O
> df = table.to_pandas()
> ```

---

## File 4: `add_greeks.py` (719 lines) ⭐ BIGGEST OPTIMIZATION TARGET

**What it does:** Computes BSM Greeks (Delta, Gamma) for 2.9M+ rows. Uses `scipy.stats.norm` and `scipy.optimize.brentq`.

**Current bottleneck:** CPU-bound — BSM math on millions of rows, especially the IV back-calculation loop.

### Optimization Opportunities

| Category | Finding | Impact |
|---|---|---|
| **Vectorize** | ✅ `bsm_greeks_vectorized()` (L129-142) — already vectorized with NumPy. Good. | ⚪ |
| **Vectorize** | ✅ `resolve_sigma_array()` case 1 (L192-194) — vectorized IV conversion. Good. | ⚪ |
| **Vectorize** | 🔴 `resolve_sigma_array()` case 2 (L208-212) — **SCALAR LOOP** calling `implied_vol_scalar()` per row via `brentq`. This is the #1 CPU bottleneck in the entire pipeline. Each call does iterative root-finding. | 🔴 |
| **Minimize I/O** | 🔴 `process_equity_monthly()` L278: reads entire parquet into memory, modifies, writes back. For large monthly files (~280K rows), this is fine. But `_rebuild_equity_yearly()` L361 then reads ALL monthly files AGAIN to rebuild yearly. **Double read.** | 🔴 |
| **Minimize I/O** | 🟡 `process_index_daily()` L383: reads + writes each daily file (248 files/year for NIFTY). Could batch. | 🟡 |
| **Data Structures** | `expiry_map` at L285-288 — ✅ dict lookup for per-date expiry. Efficient. | ⚪ |
| **Caching** | 🟡 `get_monthly_expiry()` — called per unique trade date per file. The underlying function does date arithmetic each time. Could cache results in a `{(year,month): expiry_date}` dict. | 🟡 |
| **Caching** | 🟢 `norm.cdf` and `norm.pdf` — scipy recomputes each time. For repeated delta values, caching is impractical (continuous inputs). | ⚪ |
| **Globals** | `RISK_FREE_RATE`, `MAX_SIGMA`, `MIN_T` — read-only constants, fine. | ⚪ |
| **C++/Cython** | 🔴 **YES — THIS IS WHERE C++/CYTHON SHINES.** | 🔴 |

> [!CAUTION]
> ### The #1 Target for C++/Cython: `implied_vol_scalar()` (L145-167)
> 
> This function is called **per row** in a Python for-loop (L208-212) for every row where stored IV is missing/zero. Each call invokes `brentq` (iterative root-finding, ~20-50 iterations of BSM pricing per row).
> 
> **Current flow:**
> ```
> for i in bc_idx:                              # Python loop
>     sv = implied_vol_scalar(price[i], ...)     # calls brentq
>         → bsm_call_price(S, K, T, r, sigma)   # called 20-50× per row
>             → np.log, np.exp, norm.cdf         # scipy overhead per call
> ```
> 
> **Why it's slow:** Python function call overhead × scipy overhead × 20-50 iterations × N rows.
> 
> **Cython solution:**
> - Write `implied_vol_scalar` in Cython with typed variables
> - Use C-level `math.h` functions (`log`, `exp`, `sqrt`) instead of NumPy
> - Use a C-level normal CDF approximation instead of `scipy.stats.norm.cdf`
> - Use bisection directly in C instead of `scipy.optimize.brentq`
> - **Expected speedup: 10-50×** for the back-calculation loop
> 
> **Alternative: Vectorized Newton-Raphson**
> - Instead of per-row `brentq`, implement Newton's method on the entire array simultaneously
> - All rows converge in ~5-8 iterations (BSM vega is the analytical derivative)
> - Pure NumPy, no Cython needed
> - **Expected speedup: 20-100×**

---

## File 5: `fetch_futures.py` (779 lines)

**What it does:** Builds synthetic continuous futures from options data (put-call parity).

**Current bottleneck:** Mix of I/O (reading source options parquets) and CPU (groupby + resample).

### Optimization Opportunities

| Category | Finding | Impact |
|---|---|---|
| **Vectorize** | Synthetic future calculation is already `close_CE - close_PE + strike` — vectorized. | ⚪ |
| **Minimize I/O** | Source options files are read with `pd.read_parquet()` — reads full file even though only ATM rows (offset=0) are needed. **Could use column/row filtering with PyArrow.** | 🟡 |
| **Data Structures** | Roll calendar built with lists, converted to DataFrame. Fine. | ⚪ |
| **Caching** | `load_stock_list()` — same Excel parsing as other files. Should share a cached version. | 🟡 |
| **C++/Cython** | ❌ Not useful — pandas groupby + resample already in C. | ⚪ |

> [!TIP]
> **Read only the columns you need from source parquets:**
> ```python
> # Instead of reading ALL columns:
> df = pd.read_parquet(file)
> 
> # Read only the 5 you need:
> df = pd.read_parquet(file, columns=["datetime", "strike_offset", "close_CE", "close_PE", "strike", "spot", "oi_CE"])
> ```
> This can reduce memory usage by 60-70% and speed up reads by 30-50%.

---

## File 6: `verify_data.py` (1256 lines)

**What it does:** Reads metadata from all parquet files, generates console report + Excel report.

**Current bottleneck:** I/O — thousands of `os.path.exists()` + `pq.read_metadata()` calls.

### Optimization Opportunities

| Category | Finding | Impact |
|---|---|---|
| **Vectorize** | ✅ Stock list extraction already uses `str.strip().str.upper()`. Done in v5.1. | ⚪ |
| **Minimize I/O** | ✅ `pq.read_metadata()` — already metadata-only, no data read. Done in v5.1. | ⚪ |
| **Minimize I/O** | 🟡 `verify_index_year()` L136: loops through each calendar day with `os.path.exists()`. **Could use `os.scandir()` once on the directory, build a set, then do O(1) lookups.** | 🟡 |
| **Minimize I/O** | 🟡 Same issue in `verify_equity_stock_year()` — per-month `os.path.exists()` calls. | 🟡 |
| **Data Structures** | ✅ `_has_greek_cols()` uses frozenset for column lookup. Done in v5.1. | ⚪ |
| **Caching** | ✅ `load_equity_stock_list()` cached. Done in v5.1. | ⚪ |
| **Caching** | 🟡 Trading calendar CSVs read fresh each time. Cache in module-level dict. | 🟡 |
| **C++/Cython** | ❌ I/O bound, not CPU bound. | ⚪ |

> [!TIP]
> **Pre-scan directory tree once:**
> ```python
> # Instead of 248 × os.path.exists():
> existing_files = set()
> for root, dirs, files in os.walk(raw_base):
>     for f in files:
>         if f.endswith(".parquet"):
>             existing_files.add(os.path.join(root, f))
> 
> # Then O(1) lookup:
> if daily_file in existing_files:
>     ...
> ```
> One `os.walk` replaces 248+ syscalls with 1.

---

## File 7: `duckdb_query.py` (825 lines)

**What it does:** Query interface using DuckDB — loads parquets on-demand for analysis.

**Current bottleneck:** DuckDB itself handles parallelism and columnar reads — already very fast.

### Optimization Opportunities

| Category | Finding | Impact |
|---|---|---|
| **Minimize I/O** | `glob.glob()` called inside every query function (L109-111, L125-127, etc.) — scans filesystem each time. | 🟡 |
| **Data Structures** | `search_equity_stock()` L242-257: iterates 3 cap dirs + re-parses Excel to find a stock. **Could build a `{stock_name: cap}` lookup dict once at module load.** | 🟡 |
| **Caching** | 🔴 `glob.glob()` results should be cached. File list doesn't change mid-session. Build once, reuse. | 🔴 |
| **Caching** | `search_equity_stock()` called repeatedly from various load functions. Cache result. | 🟡 |
| **C++/Cython** | ❌ DuckDB is already native C++. | ⚪ |

> [!TIP]
> **Cache file discovery at module load:**
> ```python
> _FILE_CACHE = {}
> 
> def _get_files(key, pattern):
>     if key not in _FILE_CACHE:
>         _FILE_CACHE[key] = sorted(glob.glob(pattern))
>     return _FILE_CACHE[key]
> ```

---

## File 8: `config.py` (143 lines)

**What it does:** Pure configuration — constants and settings.

**Optimization:** None needed. This file is read once at import time. All values are constants.

---

## Cross-File Opportunities

### 1. Shared Stock List Cache
`load_equity_stock_list()` / `load_stock_list()` / `load_equity_stocks()` all parse `STOCKS.xlsx` independently. **Create one shared, cached function.**

### 2. Shared Calendar Cache
`pd.read_csv(trading_days_YEAR.csv)` is called in: `fetch_index.py`, `fetch_equity.py`, `build_rollups.py`, `add_greeks.py`, `verify_data.py`. **Cache in a module-level dict keyed by year.**

### 3. `MONTHS` Dict Duplication
The `MONTHS = {1: "JANUARY", ...}` dict is copy-pasted in 7 files. **Move to `config.py` once, import everywhere.**

### 4. `_has_greek_cols()` Duplication
Defined in both `build_rollups.py` and `verify_data.py`. **Move to a shared utils module.**

---

## Priority Ranking — What to Do First

| Priority | File | Optimization | Effort | Speedup |
|---|---|---|---|---|
| **1** | `config.py` | Set `PARALLEL_WORKERS = 3` | 1 second | **3× for fetch_equity** |
| **2** | `add_greeks.py` | Vectorized Newton-Raphson IV solver | Medium (NumPy) | **20-100× for IV backcalc** |
| **3** | `build_rollups.py` | Use `pq.read_table(files)` batch read | Low | **2-5× for rollup builds** |
| **4** | `fetch_futures.py` | Column-selective parquet reads | Low | **30-50% for futures build** |
| **5** | `verify_data.py` | Pre-scan dirs with `os.walk` | Low | **20-40% for verification** |
| **6** | `duckdb_query.py` | Cache glob results + stock lookup | Low | **Faster interactive queries** |
| **7** | `add_greeks.py` | Cython IV solver | High (learn Cython) | **50-100× for IV backcalc** |
| **8** | Cross-file | Shared caches + deduplicate MONTHS | Low | **Cleaner code, minor speed** |

---

## Where C++/Cython/nanobind Would Help

| Library | Where | What | Realistic Speedup |
|---|---|---|---|
| **Cython** | `add_greeks.py` → `implied_vol_scalar()` | BSM root-finding loop | 10-50× |
| **Cython** | `add_greeks.py` → `bsm_greeks_vectorized()` | Replace scipy.norm with C math | 2-5× |
| **nanobind** | `add_greeks.py` → custom BSM engine | Full C++ BSM pricing | 50-100× |
| **pybind11** | Same as nanobind, older API | Same | 50-100× |
| **cppyy** | Quick prototype of C++ BSM | Testing C++ approach | 50-100× |
| All of above | `fetch_*.py` | ❌ Network-bound, no benefit | 0% |
| All of above | `verify_data.py` | ❌ I/O-bound, no benefit | 0% |
| All of above | `duckdb_query.py` | ❌ DuckDB already C++ | 0% |
| All of above | `build_rollups.py` | ❌ PyArrow/Pandas already C | 0% |

> [!IMPORTANT]
> **The only file where C++/Cython is worth the effort is `add_greeks.py`** — specifically the `implied_vol_scalar()` function and potentially the full BSM engine. Every other file's bottleneck is either network or disk I/O, which C++ cannot speed up.
>
> However, the **vectorized Newton-Raphson approach** (pure NumPy, no Cython needed) would give you 80% of the Cython speedup with 10% of the effort. This should be tried first before investing in a compiled solution.
