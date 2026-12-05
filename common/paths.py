"""Shared paths and small helpers for every stage.

All paths are resolved from the repository root, so every stage can be run
from any working directory.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
REFERENCE_DIR = DATA_DIR / "reference"
PROCESSED_DIR = DATA_DIR / "processed"
QUARANTINE_DIR = DATA_DIR / "quarantine"
OUTPUT_DIR = ROOT / "output"
CHARTS_DIR = OUTPUT_DIR / "charts"
WAREHOUSE_DB = OUTPUT_DIR / "warehouse.db"
SUMMARY_JSON = OUTPUT_DIR / "summary.json"


def ensure_dirs() -> None:
    for d in (DATA_DIR, RAW_DIR, REFERENCE_DIR, PROCESSED_DIR, QUARANTINE_DIR,
              OUTPUT_DIR, CHARTS_DIR):
        d.mkdir(parents=True, exist_ok=True)


def rel(path) -> str:
    """Path relative to the repo root, for printing."""
    p = Path(path).resolve()
    try:
        return str(p.relative_to(ROOT))
    except ValueError:
        return str(p)
