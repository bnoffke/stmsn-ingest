"""Compare our 2010 -> 2020 crosswalk with a locally downloaded NHGIS one.

    uv run python scripts/compare_nhgis_crosswalk.py nhgis_bg2010_bg2020_55.zip crosswalk.parquet

Read-only and local: NHGIS files may not be redistributed, so never copy one to a
bucket. Download needs a free IPUMS account: https://www.nhgis.org/geographic-crosswalks
"""

import argparse
import sys

import pandas as pd

WEIGHTS = {
    "weight_population": "wt_pop",
    "weight_housing_units": "wt_hu",
    "weight_households": "wt_hh",
    "weight_owners": "wt_ownhu",
    "weight_renters": "wt_renthu",
}


def compare(ours: pd.DataFrame, nhgis: pd.DataFrame) -> pd.DataFrame:
    """Per measure: the share of each source area allocated differently."""
    ids = [c for c in nhgis.columns if c.endswith("ge")]  # GEOID columns, e.g. bg2010ge
    if len(ids) != 2:
        raise SystemExit(f"expected two GEOID columns ending in 'ge', found {ids}")
    source = next(c for c in ids if "2010" in c)
    target = next(c for c in ids if "2020" in c)
    theirs = nhgis.rename(columns={source: "source_geoid", target: "target_geoid"})
    theirs = theirs[theirs["source_geoid"].isin(set(ours["source_geoid"]))]
    merged = ours.merge(theirs, on=["source_geoid", "target_geoid"], how="outer")
    rows = []
    for mine, other in WEIGHTS.items():
        gap = (merged[mine].fillna(0) - merged[other].fillna(0)).abs()
        # Half the absolute differences is the share sent somewhere else.
        moved = gap.groupby(merged["source_geoid"]).sum() / 2
        rows.append(
            {
                "measure": mine.removeprefix("weight_"),
                "mean_moved": moved.mean(),
                "p95_moved": moved.quantile(0.95),
                "max_moved": moved.max(),
                "worst_source": moved.idxmax(),
            }
        )
    return pd.DataFrame(rows)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("nhgis", help="NHGIS crosswalk ZIP or CSV")
    parser.add_argument("ours", help="local crosswalk parquet, e.g. from census --dry-run")
    args = parser.parse_args()
    nhgis = pd.read_csv(args.nhgis, dtype=str)
    weights = [c for c in nhgis.columns if c.startswith("wt_")]
    nhgis[weights] = nhgis[weights].astype("float64")
    print(compare(pd.read_parquet(args.ours), nhgis).to_string(index=False))
    return 0


if __name__ == "__main__":
    sys.exit(main())
