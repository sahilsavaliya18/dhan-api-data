# ============================================================
#  organize_project.py — ONE-TIME MIGRATION SCRIPT (DEPRECATED)
#
#  This script was used ONCE to reorganize files into the
#  dhan_pipeline/ package structure. It is NOT part of the
#  regular pipeline and should NOT be run again.
#
#  Kept in repo for historical reference only.
# ============================================================

import os
import shutil
import re

# ── 1. DEFINITIONS ──────────────────────────────────────────────
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PIPELINE_DIR = os.path.join(BASE_DIR, "dhan_pipeline")
TOOLS_DIR = os.path.join(BASE_DIR, "tools")

PIPELINE_FILES = [
    "config.py",
    "shared_utils.py",
    "setup_folders.py",
    "fetch_index.py",
    "fetch_equity.py",
    "fetch_futures.py",
    "add_greeks.py",
    "build_rollups.py",
    "verify_data.py"
]

TOOLS_FILES = [
    "duckdb_query.py",
    "diagnose_futures.py",
    "fix_historical_strikes.py"
]

# Create directories
os.makedirs(PIPELINE_DIR, exist_ok=True)
os.makedirs(TOOLS_DIR, exist_ok=True)

# Create __init__.py files
with open(os.path.join(PIPELINE_DIR, "__init__.py"), "w") as f:
    f.write("# Core pipeline package\n")
with open(os.path.join(TOOLS_DIR, "__init__.py"), "w") as f:
    f.write("# Utility tools\n")

# ── 2. MOVE FILES ───────────────────────────────────────────────
for file in PIPELINE_FILES:
    src = os.path.join(BASE_DIR, file)
    if os.path.exists(src):
        shutil.move(src, os.path.join(PIPELINE_DIR, file))
        print(f"Moved {file} -> dhan_pipeline/")

for file in TOOLS_FILES:
    src = os.path.join(BASE_DIR, file)
    if os.path.exists(src):
        shutil.move(src, os.path.join(TOOLS_DIR, file))
        print(f"Moved {file} -> tools/")

# Rename Requirements.txt
req_txt = os.path.join(BASE_DIR, "Requirements.txt")
if os.path.exists(req_txt):
    os.rename(req_txt, os.path.join(BASE_DIR, "requirements.txt"))
    print("Renamed Requirements.txt -> requirements.txt")

# ── 3. UPDATE IMPORTS ───────────────────────────────────────────
# We need to change `from config import` to `from dhan_pipeline.config import` etc.
# The modules inside dhan_pipeline are: config, shared_utils, setup_folders
# We'll just replace the module names if they are imported locally.

MODULES_TO_FIX = ["config", "shared_utils", "setup_folders"]

def update_imports_in_file(filepath):
    if not os.path.exists(filepath):
        return

    with open(filepath, "r", encoding="utf-8") as f:
        content = f.read()

    changed = False
    for mod in MODULES_TO_FIX:
        # Match `from config import ...`
        pattern_from = rf"^from\s+{mod}\s+import"
        repl_from = f"from dhan_pipeline.{mod} import"
        new_content = re.sub(pattern_from, repl_from, content, flags=re.MULTILINE)
        if new_content != content:
            changed = True
            content = new_content

        # Match `import config`
        pattern_import = rf"^import\s+{mod}$"
        repl_import = f"from dhan_pipeline import {mod}"
        new_content = re.sub(pattern_import, repl_import, content, flags=re.MULTILINE)
        if new_content != content:
            changed = True
            content = new_content

    if changed:
        with open(filepath, "w", encoding="utf-8") as f:
            f.write(content)
        print(f"Updated imports in {filepath}")

# Update imports in all moved files
for file in PIPELINE_FILES:
    update_imports_in_file(os.path.join(PIPELINE_DIR, file))
for file in TOOLS_FILES:
    update_imports_in_file(os.path.join(TOOLS_DIR, file))

# ── 4. CREATE MAIN RUNNER ───────────────────────────────────────
main_script = """import sys
import argparse

def main():
    print("============================================================")
    print("  DHAN DATA PIPELINE — CLI RUNNER")
    print("============================================================")
    
    parser = argparse.ArgumentParser(description="Run pipeline steps")
    parser.add_argument("step", choices=[
        "setup", "index", "equity", "futures", "greeks", "rollups", "verify"
    ], help="The pipeline step to run")
    
    args = parser.parse_args()
    
    if args.step == "setup":
        from dhan_pipeline import setup_folders
        setup_folders.main()
    elif args.step == "index":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.fetch_index"])
    elif args.step == "equity":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.fetch_equity"])
    elif args.step == "futures":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.fetch_futures"])
    elif args.step == "greeks":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.add_greeks"])
    elif args.step == "rollups":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.build_rollups"])
    elif args.step == "verify":
        from dhan_pipeline import verify_data
        verify_data.main()

if __name__ == "__main__":
    main()
"""

with open(os.path.join(BASE_DIR, "main.py"), "w", encoding="utf-8") as f:
    f.write(main_script)

print("\n✅ Project successfully reorganized!")
print("Run `python main.py -h` to see the new CLI.")
