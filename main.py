import sys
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
        setup_folders.main()  # type: ignore[attr-defined]
    elif args.step == "index":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.fetch_index"], check=True)
    elif args.step == "equity":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.fetch_equity"], check=True)
    elif args.step == "futures":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.fetch_futures"], check=True)
    elif args.step == "greeks":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.add_greeks"], check=True)
    elif args.step == "rollups":
        import subprocess
        subprocess.run([sys.executable, "-m", "dhan_pipeline.build_rollups"], check=True)
    elif args.step == "verify":
        from dhan_pipeline import verify_data
        verify_data.main()  # type: ignore[attr-defined]

if __name__ == "__main__":
    main()
