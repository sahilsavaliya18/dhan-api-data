# 🛡️ Lessons Learned — Risk Prevention Checklist for Data Pipeline Projects

> **What this is:** A battle-tested checklist of risks and abnormalities discovered during a pre-mortem analysis of the FETCH_v5 Dhan Options & Futures Data Pipeline. Every item here was a **real bug, real risk, or real near-miss** found in production code.
>
> **How to use it:** Read this **before writing a single line of code** on any new data engineering, API-based, or financial data project. Use it as a preventive checklist, not a reactive fix list.

---

## Table of Contents

1. [🔐 Credential & Secret Management](#1--credential--secret-management)
2. [📊 Data Integrity & Silent Corruption](#2--data-integrity--silent-corruption)
3. [🔢 Mathematical & Financial Accuracy](#3--mathematical--financial-accuracy)
4. [📅 Calendar & Date Logic](#4--calendar--date-logic)
5. [🏗️ Code Architecture & Hygiene](#5--code-architecture--hygiene)
6. [🔄 Crash Recovery & Resilience](#6--crash-recovery--resilience)
7. [📡 External API Dependencies](#7--external-api-dependencies)
8. [💾 Storage & Infrastructure](#8--storage--infrastructure)
9. [🧪 Testing & Verification](#9--testing--verification)
10. [👤 Project & Team Risks](#10--project--team-risks)

---

## 1. 🔐 Credential & Secret Management

### Risk: `.gitignore` path mismatch leaks credentials

**What happened:** `.gitignore` excluded `config.py` at the root, but the actual config with API tokens lived at `dhan_pipeline/config.py` — a **different path** not covered by the exclusion.

**Prevention checklist:**
- [ ] Use **`.env` files + `python-dotenv`** for all secrets (industry standard)
- [ ] Verify `.gitignore` covers ALL paths where secrets could exist, not just root
- [ ] Run `git log --all -p | grep -i "token\|password\|secret\|api.key"` before any public push
- [ ] Add a **pre-commit hook** that fails on patterns like `access-token`, `api_key`, `password =`
- [ ] Use `config_template.py` with placeholders like `YOUR_TOKEN_HERE` and never commit the real config
- [ ] If credentials leak into Git history: rotate tokens immediately, then use BFG Repo-Cleaner

### Rule of Thumb
> **Never store secrets in Python files.** Use environment variables or `.env` files. If a value would be dangerous in public, it doesn't belong in a `.py` file.

---

## 2. 📊 Data Integrity & Silent Corruption

### Risk: Inner join silently drops valid data

**What happened:** A merge of CALL (CE) and PUT (PE) options data used `how="inner"`. When one leg was illiquid (common for far-OTM strikes), the inner join **silently dropped the entire row** — no error, no warning, no log. Years of index data had missing strikes.

**Prevention checklist:**
- [ ] Default to `how="outer"` for data merges unless you have a documented reason for inner
- [ ] After any merge, log the row count: `log.info(f"Before merge: {len(left)} + {len(right)} → After: {len(merged)}")`
- [ ] Add a `data_availability` flag column to explicitly mark incomplete records
- [ ] Never silently drop data — always log what was lost and why
- [ ] When you fix a merge bug in one file, **search the entire codebase** for the same pattern

### Risk: Applying a fix to one file but not its copy

**What happened:** The inner→outer join fix was applied to `fetch_equity.py` but the identical code in `fetch_index.py` was overlooked. The bug persisted for months.

**Prevention rule:**
> **After fixing any bug, immediately grep the entire codebase for the same pattern.** Duplicated code means duplicated bugs.

---

## 3. 🔢 Mathematical & Financial Accuracy

### Risk: Hardcoded constants that should be time-varying

**What happened:** A risk-free rate of 10% was hardcoded for all years (2021–2026). India's actual 91-day T-bill rate ranged from 3.3% to 7.2% during this period. Every delta and gamma calculation was systematically wrong.

**Prevention checklist:**
- [ ] Never hardcode financial parameters that change over time (interest rates, volatility caps, etc.)
- [ ] Use CSV/JSON lookup tables with date ranges for time-varying parameters
- [ ] Document the **source** of every financial constant (RBI circular number, NSE bulletin, etc.)
- [ ] Add comments explaining **why** a specific value was chosen, not just what it is
- [ ] Add a sanity check: if your delta values are systematically off by > 5%, suspect your rate

### Rule of Thumb
> **If a value changes across years, it's not a constant — it's data.** Store it in a file, not in code.

---

## 4. 📅 Calendar & Date Logic

### Risk: Estimated holidays vs verified holidays

**What happened:** 2026 NSE holidays were estimated from religious dates, resulting in **8 wrong dates out of 12** and **6 missing holidays**. Two holidays fell on weekends (not trading holidays). This cascaded into wrong expiry dates → wrong DTE → wrong Greeks → wrong backtest results.

**Prevention checklist:**
- [ ] NEVER estimate holidays — always verify from the official exchange circular
- [ ] Add a **comment with the source URL or circular number** for every holiday list
- [ ] Remember: holidays on weekends are NOT trading holidays (obvious, but frequently missed)
- [ ] Test trading day count: most years have 245–255 trading days. If yours differs significantly, investigate
- [ ] Write automated tests that verify known expiry dates against historical data

### Risk: Expiry calculation doesn't account for holiday shifts

**What happened:** When the last Thursday of the month was a holiday, the expiry needed to shift backward. Without explicit handling, the wrong expiry date was used for all days after the actual expiry in that month.

**Prevention rule:**
> **Test expiry calculations against at least 12 known historical values before trusting them.** Financial date logic is where most bugs hide.

---

## 5. 🏗️ Code Architecture & Hygiene

### Risk: Constants duplicated across multiple files

**What happened:** The `MONTHS` dictionary was defined independently in **5 separate files**. When `shared_utils.py` was created as the single source of truth, three files still kept their local copies. Any future change to month names would need to be made in 5 places.

**Prevention checklist:**
- [ ] Define constants in ONE file, import everywhere else
- [ ] After creating a shared module, **delete all local copies** and add imports
- [ ] Use your IDE's "Find all references" to verify no orphaned definitions remain
- [ ] Name the shared file clearly: `constants.py`, `shared_utils.py`, etc.

### Risk: Hardcoded absolute paths in scripts

**What happened:** A project organization script had `BASE_DIR = r"d:\OneDrive\Desktop\..."`. Any other user running this would corrupt their filesystem or crash.

**Prevention rule:**
> **Never use absolute paths in committed code.** Use `os.path.dirname(__file__)`, `Path(__file__).parent`, or configuration files.

### Risk: Wrong import paths that work by accident

**What happened:** `from setup_folders import get_trading_days` worked because `sys.path.insert(0, ...)` happened to include the right directory. But it would crash under different working directories or in production deployments.

**Prevention rule:**
> **Always use fully qualified package imports** (`from dhan_pipeline.setup_folders import ...`). If it only works because of `sys.path` hacks, it's not portable.

### Risk: subprocess.run() without check=True

**What happened:** `main.py` ran pipeline steps via `subprocess.run()` without `check=True`. When a fetch step failed (exit code 1), the downstream Greek calculation step ran on incomplete data — no error was raised.

**Prevention rule:**
> **Always use `subprocess.run(..., check=True)`.** If a step fails, the pipeline should stop, not silently continue with bad data.

---

## 6. 🔄 Crash Recovery & Resilience

### Risk: In-memory counters not persisted across crashes

**What happened:** A rate limiter tracked API call count in memory (`_daily_count = 0`). The state file saved it, but the constructor never read it back. A crash at 17,500 requests → restart with count = 0 → potentially exceed 20K daily API cap → account ban risk.

**Prevention checklist:**
- [ ] If you have a counter that matters (API calls, retries, progress), **persist it to disk**
- [ ] On init, check for persisted state and **restore it** if same session/day
- [ ] Add a safety margin to rate limits (use 18K when the cap is 20K)
- [ ] Log the restored count so you know crash recovery worked

### Risk: Cached data that never refreshes

**What happened:** A Security Master CSV was downloaded once and cached forever. New stocks added to NSE would fail to resolve because the cached file was months old.

**Prevention rule:**
> **All cached files should have a staleness check.** If the file is > N days old, re-download. Log the file age so you can spot stale caches in logs.

---

## 7. 📡 External API Dependencies

### Risk: Relying on undocumented API endpoints

**What happened:** The entire pipeline depends on Dhan's `/v2/charts/rollingoption` endpoint, which is described as "unique and undocumented in standard API references." Undocumented APIs can change without notice.

**Prevention checklist:**
- [ ] Document every API endpoint you depend on, with version and discovery date
- [ ] Set up a monthly check: make one test call and verify the response schema
- [ ] Have a fallback plan if the endpoint disappears (alternative data source? manual download?)
- [ ] Pin to API version if available (e.g., `/v2/` not just `/charts/`)

### Risk: API token expiry during long-running fetches

**What happened:** Multi-hour fetch runs would fail mid-way when the API token expired. The error was logged but no retry mechanism existed for token refresh.

**Prevention rule:**
> **For long-running API jobs, implement token refresh or at minimum detect 401 errors and exit cleanly with a clear message about token expiry.**

---

## 8. 💾 Storage & Infrastructure

### Risk: Running data pipelines on cloud-synced directories

**What happened:** The project lived on `OneDrive\Desktop`. During long-running parquet writes, OneDrive's file sync could cause file lock conflicts, partial writes, or sync conflicts.

**Prevention checklist:**
- [ ] Store data directories OUTSIDE cloud sync folders (OneDrive, Dropbox, Google Drive)
- [ ] If you must use cloud storage, pause sync during long writes
- [ ] Use atomic writes: write to a temp file, then rename (parquet does this by default)

### Risk: No disk space check before generating 200 GB of data

**What happened:** No check existed. Running out of disk mid-write would corrupt parquet files irreversibly.

**Prevention rule:**
> **Add a disk space check at the start of any job that generates > 1 GB of data.** Exit with a clear error message instead of corrupting data.

### Risk: No backup strategy for data that takes weeks to regenerate

**What happened:** 50–200 GB of parquet data lived on a personal drive with no backup. Re-fetching would take weeks of API quota.

**Prevention rule:**
> **If regenerating your data costs more than 1 day of effort, you need a backup strategy.** Document it in the README.

---

## 9. 🧪 Testing & Verification

### Risk: Zero automated tests in a mathematically complex project

**What happened:** A project with BSM Greeks, vectorized IV solving, expiry date calculations, and 9 historical bugs had **zero test files**. Every bug was found in production, not in testing.

**Prevention checklist:**
- [ ] Write tests BEFORE the code works, not after it breaks
- [ ] Minimum viable test suite for a financial data pipeline:
  - Date/calendar calculations (known inputs → known outputs)
  - Mathematical formulas (put-call parity, delta bounds, gamma positivity)
  - Data merges (row count before vs after, no silent drops)
  - Golden file tests (known input → exact expected output)
- [ ] Run tests on every change, not just before releases
- [ ] Your verification script is NOT a test suite — tests must fail loudly with assertions

### Rule of Thumb
> **If your code has any of these, it needs tests immediately:**
> - Financial calculations (options pricing, Greeks, P&L)
> - Date/calendar logic (expiry, holidays, trading days)
> - Data merges or transformations
> - API response parsing

---

## 10. 👤 Project & Team Risks

### Risk: Single-person project with no bus factor

**What happened:** Only one person understood the API quirks, expiry rule changes, DTE rollover logic, and the "why" behind 9 historical bug fixes. If they stepped away, the pipeline would become unmaintainable.

**Prevention checklist:**
- [ ] Add inline comments explaining **WHY**, not just what (the code shows what)
- [ ] Write an Architecture Decision Record (ADR) for non-obvious design choices
- [ ] The README should explain the "why" behind constraints, not just the "how"
- [ ] Document every bug fix with: what broke, why, how it was fixed, and how to verify

### Risk: Building infrastructure without validating the end use case

**What happened:** Three major versions of infrastructure improvements (v5.1, v5.2, v5.3) but no actual backtest had ever been run on the data. The pipeline was potentially over-engineered for a use case that was never tested.

**Prevention rule:**
> **Build the simplest end-to-end proof first.** Before optimizing the pipeline, run one real backtest. If the data doesn't work for its intended purpose, no amount of infrastructure matters.

---

## Quick-Reference Prevention Matrix

| Risk Category | Prevention Action | When to Apply |
|--------------|-------------------|---------------|
| **Credentials** | Use `.env` + pre-commit hooks | Project setup (day 1) |
| **Data integrity** | Default to outer joins, log row counts | Every merge/transform |
| **Financial accuracy** | Store time-varying params in CSV, not code | Any financial calculation |
| **Calendar logic** | Verify against official circulars, write tests | Before adding any new year |
| **Code duplication** | One definition, import everywhere | After creating shared modules |
| **Absolute paths** | Use `__file__`-relative paths only | Every file path in code |
| **Import paths** | Use fully qualified package imports | Every import statement |
| **Error propagation** | `check=True` for subprocess, explicit error handling | Every pipeline step |
| **Rate limiting** | Persist counters, restore on restart | Any API-heavy script |
| **Cache staleness** | Add age check, auto-refresh | Any cached external data |
| **API dependency** | Document, version-pin, monthly health check | Any external API |
| **Storage** | Disk space check, no cloud sync dirs, backups | Data-heavy projects |
| **Testing** | Test before shipping, not after breaking | Always |
| **Bus factor** | Document WHY, not just HOW | Every non-obvious decision |

---

## How This Document Was Created

This lessons-learned guide was generated from a **pre-mortem analysis** using the Tiger / Paper Tiger / Elephant risk classification framework. The pre-mortem identified 24 risks across 5 categories:

- **15 Tigers** (real risks with evidence) — 6 were launch-blocking
- **5 Paper Tigers** (risks that seemed scary but weren't) — important to distinguish from real risks
- **4 Elephants** (risks everyone knows about but no one talks about)

The pre-mortem methodology forces you to imagine the project has **already failed** 14 days after launch, then work backward to identify why. This prospective hindsight technique (from Gary Klein's research) consistently identifies risks that forward-looking planning misses.

> **Recommendation:** Run a pre-mortem analysis on every significant project before launch. It takes 2–4 hours and consistently finds 3–5 risks that would have been missed otherwise.

---

*Last updated: 2026-06-22 | Source project: FETCH_v5 Dhan Options & Futures Data Pipeline*
