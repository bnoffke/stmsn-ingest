"""Schema for a census dataset, shared by config/census_datasets.yaml and dbt's
``meta.ingest``. Unknown keys are rejected: a typo must fail loudly."""

import re
from typing import Literal, Optional

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

API_BASE = "https://api.census.gov/data"
GEO_BASE = "https://www2.census.gov/geo"

Geography = Literal["block", "block_group", "tract", "place", "area"]

#: kind -> (allowed geographies, fields that must be given)
_RULES = {
    "acs": ({"block_group", "tract", "area"}, ("survey", "tables")),
    "decennial": ({"block", "block_group", "tract", "area"}, ("variables",)),
    "boundaries": ({"block", "block_group", "tract", "place"}, ()),
    "block_relationship": ({"block"}, ()),
    "crosswalk": ({"block_group", "tract"}, ("source_geography",)),
}
_OPTIONAL_FIELDS = ("survey", "tables", "variables", "source_geography")


class CensusOptions(BaseModel):
    """What to fetch. ``geography: area`` means the county plus the listed places."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["acs", "decennial", "boundaries", "block_relationship", "crosswalk"]
    geography: Geography
    vintages: list[int] = Field(min_length=1)
    survey: Optional[Literal["acs1", "acs5"]] = None
    tables: Optional[list[str]] = None
    #: first vintage of a table that is newer than the series, e.g. {B23025: 2011}
    tables_since: Optional[dict[str, int]] = None
    #: shared name -> canonical code, e.g. {renter_occupied: H4_004}
    variables: Optional[dict[str, str]] = None
    source_geography: Optional[Literal["block_group", "tract"]] = None

    @field_validator("variables")
    @classmethod
    def _canonical_codes(cls, value):
        for code in (value or {}).values():
            if not re.fullmatch(r"[PH]\d+_\d{3}", code):
                raise ValueError(f"decennial code must look like P5_003, got {code!r}")
        return value

    @model_validator(mode="after")
    def _fields_match_kind(self):
        geographies, required = _RULES[self.kind]
        if self.geography not in geographies:
            raise ValueError(f"kind {self.kind} does not support geography {self.geography}")
        for name in _OPTIONAL_FIELDS:
            given = bool(getattr(self, name))
            if name in required and not given:
                raise ValueError(f"kind {self.kind} requires {name}")
            if name not in required and given:
                raise ValueError(f"kind {self.kind} does not take {name}")
        unknown = set(self.tables_since or {}) - set(self.tables or [])
        if unknown:
            raise ValueError(f"tables_since names tables that are not loaded: {sorted(unknown)}")
        if self.survey == "acs1" and self.geography != "area":
            raise ValueError("acs1 is only published for large areas; use geography: area")
        if self.kind == "decennial" and not set(self.vintages) <= {2010, 2020}:
            raise ValueError("decennial vintages must be 2010 or 2020")
        if self.kind in ("block_relationship", "crosswalk") and self.vintages != [2020]:
            raise ValueError(f"kind {self.kind} only exists for vintage 2020")
        if self.kind == "boundaries" and self.geography == "block" and self.vintages != [2020]:
            raise ValueError("block boundaries are only supported for vintage 2020")
        return self


class CensusDataset(CensusOptions):
    name: str
    description: str = ""
    base_url: Optional[str] = None

    def tables_for(self, vintage: int) -> list[str]:
        since = self.tables_since or {}
        return [t for t in self.tables or [] if vintage >= since.get(t, 0)]

    @property
    def needs_api_key(self) -> bool:
        return self.kind in ("acs", "decennial", "crosswalk")


class CensusArea(BaseModel):
    """FIPS codes a jurisdiction covers."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    state: str = Field(pattern=r"^\d{2}$")
    county: str = Field(pattern=r"^\d{3}$")
    places: tuple[str, ...] = ()
