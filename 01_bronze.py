from pathlib import Path
import shutil

ROOT = Path(__file__).resolve().parents[1]
RAW = ROOT / "data" / "raw"
BRONZE = ROOT / "data" / "bronze"

if not RAW.exists():
    raise FileNotFoundError(f"Raw data folder not found: {RAW}")
files = sorted(RAW.glob("*.csv"))
if not files:
    raise FileNotFoundError("No CSV files found in data/raw")

BRONZE.mkdir(parents=True, exist_ok=True)
for source in files:
    target = BRONZE / source.name
    shutil.copy2(source, target)
    print(f"Bronze copied: {source.name} ({source.stat().st_size:,} bytes)")
print(f"Bronze layer ready: {len(files)} files -> {BRONZE}")
