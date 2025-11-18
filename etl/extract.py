# etl/extract.py
# ASCII-only; Windows-safe
import sys, zipfile
from pathlib import Path
import pandas as pd

RAW = Path("data/raw")
OUT = Path("data/processed")
OUT.mkdir(parents=True, exist_ok=True)

def preview(csv_path, n=5):
    df = pd.read_csv(csv_path, nrows=n, dtype=str, low_memory=False)
    print("Columns:", list(df.columns))
    print(df.head(3))

def main():
    files = sorted(list(RAW.glob("*.csv")) + list(RAW.glob("*.csv.zip")))
    if not files:
        print("No CSVs found in data/raw. Place your file(s) there.")
        sys.exit(1)

    for f in files:
        if f.suffix == ".zip":
            with zipfile.ZipFile(f) as z:
                names = [n for n in z.namelist() if n.lower().endswith(".csv")]
                if not names:
                    print("No CSV inside:", f)
                    continue
                target = names[0]
                tmp = OUT / ("_tmp_" + Path(target).name)
                with z.open(target) as zin:
                    df = pd.read_csv(zin, nrows=1000)  # quick sniff
                print("Preview for", f, "->", target)
                print(list(df.columns))
        else:
            print("Preview for", f)
            preview(f)

if __name__ == "__main__":
    main()
