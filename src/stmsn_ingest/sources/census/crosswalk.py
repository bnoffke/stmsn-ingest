"""2010 -> 2020 crosswalk weights from public Census block files.

Each 2010 block's counts are split across the 2020 blocks it overlaps by shared
land area, then summed. A weight is the share of a source area's count that falls
in a target area, so ``sum(estimate * weight)`` by target converts a 2010-boundary
count. Medians and margins of error cannot be converted this way.

Weights are built here rather than taken from NHGIS because NHGIS data may not be
redistributed and the bronze bucket is world-readable.
"""

import pandas as pd

from stmsn_ingest.config import ConfigError

#: Decennial variables needed to build every weight.
BLOCK_VARIABLES = {
    "population": "P1_001",
    "housing_units": "H3_001",
    "households": "H3_002",
    "owned_with_mortgage": "H4_002",
    "owned_free_and_clear": "H4_003",
    "renters": "H4_004",
}
#: When a source area has none of a measure, borrow the next one's weights, so an
#: ACS count that is nonzero there is still allocated in full.
_FALLBACK = {
    "households": "housing_units",
    "owners": "households",
    "renters": "households",
    "population": "land",
    "housing_units": "land",
}
_ORDER = ["population", "housing_units", "households", "owners", "renters"]
_GEOID_LENGTH = {"block_group": 12, "tract": 11}


def _block_shares(relationship: pd.DataFrame) -> pd.Series:
    """Share of each 2010 block in each overlap: land, else water, else equal."""
    by_block = relationship["block_geoid_2010"]
    size = relationship["land_sqm_shared"].astype("float64")
    no_land = size.groupby(by_block).transform("sum") == 0
    size = size.where(~no_land, relationship["water_sqm_shared"].astype("float64"))
    empty = size.groupby(by_block).transform("sum") == 0
    size = size.where(~empty, 1.0)
    return size / size.groupby(by_block).transform("sum")


def build_crosswalk(
    relationship: pd.DataFrame, blocks: pd.DataFrame, *, source: str, target: str
) -> pd.DataFrame:
    """``blocks`` is the long decennial frame at block level for the county, 2010."""
    counts = blocks.pivot(index="geoid", columns="label", values="value")
    missing = set(BLOCK_VARIABLES) - set(counts.columns)
    if missing:
        raise ConfigError(f"crosswalk needs block variables: {sorted(missing)}")
    counts["owners"] = counts["owned_with_mortgage"] + counts["owned_free_and_clear"]

    # Source areas are those with 2010 counts, i.e. the county's own blocks.
    parts = relationship[relationship["block_geoid_2010"].isin(counts.index)].copy()
    unmatched = set(counts.index) - set(parts["block_geoid_2010"])
    if unmatched:
        raise ValueError(f"{len(unmatched)} blocks missing from the relationship file")

    share = _block_shares(parts)
    source_id = parts["block_geoid_2010"].str[: _GEOID_LENGTH[source]]
    target_id = parts["block_geoid_2020"].str[: _GEOID_LENGTH[target]]
    allocated = pd.DataFrame({"source_geoid": source_id, "target_geoid": target_id})
    for measure in _ORDER:
        allocated[measure] = parts["block_geoid_2010"].map(counts[measure]).astype("float64") * share
    allocated["land"] = parts["land_sqm_shared"] + parts["water_sqm_shared"] * 1e-6

    pairs = allocated.groupby(["source_geoid", "target_geoid"], as_index=False).sum()
    totals = pairs.groupby("source_geoid")[[*_ORDER, "land"]].transform("sum")
    weights = {"land": pairs["land"] / totals["land"]}
    for measure in _ORDER:
        own = pairs[measure] / totals[measure].where(totals[measure] > 0)
        weights[measure] = own.fillna(weights[_FALLBACK[measure]])

    result = pairs[["source_geoid", "target_geoid"]].astype("string")
    for measure in [*_ORDER, "land"]:
        result[f"weight_{measure}"] = weights[measure]
    return result
