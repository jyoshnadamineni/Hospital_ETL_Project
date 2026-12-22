from pathlib import Path
import subprocess, sys

ROOT = Path(__file__).resolve().parent
for script in ("01_bronze.py", "02_silver.py", "03_gold.py"):
    print(f"\\n===== Running {script} =====", flush=True)
    subprocess.run([sys.executable, str(ROOT / "src" / script)], cwd=ROOT, check=True)
print("\\nPipeline completed. Review the output/ directory.")
