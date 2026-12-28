"""Census Data API client: ACS tables and decennial counts as long-format frames.

The API key travels as a query parameter, so any exception text or URL from
``requests`` would leak it. Every error raised here is rebuilt from the key-free
URL and unchained from the original.
"""

import re
import time
from concurrent.futures import ThreadPoolExecutor
from functools import partial

import pandas as pd
import requests

from stmsn_ingest.config import ConfigError
from stmsn_ingest.sources.census.config import API_BASE, CensusArea

#: Estimates and MOEs at or below this are codes ("too few samples"), not values.
SENTINEL_MAX = -100_000_000
MAX_VARIABLES = 50  # API limit per request, including NAME

_CELL = re.compile(r"^(?P<variable>[A-Z]+\d+[A-Z]*_\d{3})(?P<kind>EA|MA|E|M)$")
_CELL_COLUMNS = {
    "E": "estimate",
    "M": "moe",
    "EA": "estimate_annotation",
    "MA": "moe_annotation",
}
ACS_COLUMNS = ["geoid", "name", "table_id", "variable", "label", *_CELL_COLUMNS.values()]
DECENNIAL_COLUMNS = ["geoid", "name", "table_id", "variable", "label", "value"]

_GEOID_PARTS = {
    "block": ["state", "county", "tract", "block"],
    "block_group": ["state", "county", "tract", "block group"],
    "tract": ["state", "county", "tract"],
    "county": ["state", "county"],
    "place": ["state", "place"],
}


class CensusApiError(RuntimeError):
    pass


class NotPublishedError(CensusApiError):
    """404: this vintage does not exist (yet)."""


def geography_queries(geography: str, area: CensusArea) -> list[tuple[str, dict]]:
    """(level, for/in parameters) for each request a geography needs."""
    county = f"state:{area.state} county:{area.county}"
    if geography == "area":
        queries = [("county", {"for": f"county:{area.county}", "in": f"state:{area.state}"})]
        if area.places:
            places = ",".join(area.places)
            queries.append(("place", {"for": f"place:{places}", "in": f"state:{area.state}"}))
        return queries
    if geography == "tract":
        return [("tract", {"for": "tract:*", "in": county})]
    name = {"block": "block", "block_group": "block group"}[geography]
    return [(geography, {"for": f"{name}:*", "in": f"{county} tract:*"})]


def decennial_code(code: str, vintage: int) -> str:
    """Canonical ``P5_003`` -> 2010's ``P005003`` or 2020's ``P5_003N``."""
    table, number = code.split("_")
    if vintage == 2010:
        return f"{table[0]}{int(table[1:]):03d}{number}"
    return f"{code}N"


def _frame(rows: list[list]) -> pd.DataFrame:
    return pd.DataFrame(rows[1:], columns=rows[0])


def _geoid(df: pd.DataFrame, level: str) -> pd.Series:
    parts = _GEOID_PARTS[level]
    return df[parts].agg("".join, axis=1)


def _to_number(values: pd.Series) -> pd.Series:
    numbers = pd.to_numeric(values).astype("float64")
    return numbers.mask(numbers <= SENTINEL_MAX)


def acs_long(rows: list[list], table: str, level: str, labels: dict[str, str]) -> pd.DataFrame:
    """One ``group()`` response -> one row per geography and variable."""
    wide = _frame(rows)
    cells: dict[str, dict[str, str]] = {}
    for column in wide.columns:
        match = _CELL.match(column)
        if match and column.startswith(f"{table}_"):
            cells.setdefault(match["variable"], {})[match["kind"]] = column
    geoid = _geoid(wide, level)
    frames = []
    for variable, columns in sorted(cells.items()):
        frame = pd.DataFrame(
            {
                "geoid": geoid,
                "name": wide["NAME"],
                "table_id": table,
                "variable": variable,
                "label": labels.get(f"{variable}E"),
            }
        )
        for kind, target in _CELL_COLUMNS.items():
            raw = wide[columns[kind]] if kind in columns else pd.Series(None, index=wide.index)
            frame[target] = _to_number(raw) if kind in ("E", "M") else raw
        frames.append(frame)
    if not frames:
        raise CensusApiError(f"{table}: response contains no {table} columns")
    return _typed(pd.concat(frames, ignore_index=True)[ACS_COLUMNS])


def _typed(df: pd.DataFrame) -> pd.DataFrame:
    """Pin text columns to string: an all-null annotation column would otherwise
    be written with Parquet's null type and disagree with other vintages."""
    text = [c for c in df.columns if c not in ("estimate", "moe", "value")]
    return df.astype({c: "string" for c in text})


class CensusClient:
    def __init__(
        self,
        api_key: str | None,
        *,
        base_url: str = API_BASE,
        max_workers: int = 6,
        max_retries: int = 4,
        retry_delay: float = 1.0,
        timeout: float = 60,
    ):
        self._api_key = api_key
        self.base_url = base_url.rstrip("/")
        self.max_workers = max_workers
        self.max_retries = max_retries
        self.retry_delay = retry_delay
        self.timeout = timeout
        self._cache: dict[str, object] = {}
        # A run makes hundreds of small requests; reuse their connections.
        self._session = requests.Session()
        self._session.mount("https://", requests.adapters.HTTPAdapter(pool_maxsize=max_workers))

    def __repr__(self) -> str:
        return f"CensusClient(base_url={self.base_url!r})"

    def dataset_url(self, vintage: int, survey: str) -> str:
        """Key-free URL of an API dataset, safe to log and store."""
        if survey in ("acs1", "acs5"):
            return f"{self.base_url}/{vintage}/acs/{survey}"
        return f"{self.base_url}/{vintage}/dec/{ {2010: 'sf1', 2020: 'dhc'}[vintage] }"

    # -- transport ---------------------------------------------------------

    def _get_json(self, url: str, params: dict | None = None, *, keyed: bool = True):
        safe_url = requests.Request("GET", url, params=params).prepare().url
        if safe_url in self._cache:
            return self._cache[safe_url]
        if keyed and not self._api_key:
            raise ConfigError("CENSUS_API_KEY environment variable is required")
        sent = {**(params or {}), **({"key": self._api_key} if keyed else {})}

        problem = "no attempt made"
        for attempt in range(self.max_retries):
            if attempt:
                time.sleep(self.retry_delay * 2 ** (attempt - 1))
            try:
                response = self._session.get(
                    url, params=sent, timeout=self.timeout, allow_redirects=False
                )
            except requests.RequestException as exc:
                problem = type(exc).__name__  # its message contains the key
                continue
            status = response.status_code
            if status == 200:
                try:
                    data = response.json()
                except ValueError:
                    problem = "response is not JSON"
                    continue
                self._cache[safe_url] = data
                return data
            if status == 404:
                raise NotPublishedError(f"404 from {safe_url}")
            if status in (301, 302, 303, 307, 308):
                # An invalid or missing key is a redirect to an HTML page.
                raise CensusApiError(f"Census API rejected the key ({status}) for {safe_url}")
            if status == 429 or status >= 500:
                problem = f"HTTP {status}"
                continue
            detail = response.text[:200].replace(self._api_key or "\0", "***")
            raise CensusApiError(f"HTTP {status} from {safe_url}: {detail}")
        raise CensusApiError(f"{problem} after {self.max_retries} attempts: {safe_url}")

    def _map(self, function, items) -> list:
        with ThreadPoolExecutor(self.max_workers) as pool:
            return list(pool.map(function, items))

    # -- ACS ---------------------------------------------------------------

    def _labels(self, vintage: int, survey: str, table: str) -> dict[str, str]:
        url = f"{self.dataset_url(vintage, survey)}/groups/{table}.json"
        variables = self._get_json(url, keyed=False)["variables"]
        return {code: spec["label"] for code, spec in variables.items()}

    def _acs_table(self, table, *, survey, vintage, geography, area) -> pd.DataFrame:
        url = self.dataset_url(vintage, survey)
        queries = geography_queries(geography, area)
        # Data first: a 404 here means the vintage is not published.
        responses = [
            (level, self._get_json(url, {"get": f"group({table})", **where}))
            for level, where in queries
        ]
        labels = self._labels(vintage, survey, table)
        return pd.concat(
            [acs_long(rows, table, level, labels) for level, rows in responses],
            ignore_index=True,
        )

    def fetch_acs(
        self, tables: list[str], *, survey: str, vintage: int, geography: str, area: CensusArea
    ) -> pd.DataFrame:
        fetch = partial(
            self._acs_table, survey=survey, vintage=vintage, geography=geography, area=area
        )
        # One table first, so an unpublished vintage costs one request.
        frames = [fetch(tables[0]), *self._map(fetch, tables[1:])]
        return pd.concat(frames, ignore_index=True)

    # -- decennial ---------------------------------------------------------

    def fetch_decennial(
        self, variables: dict[str, str], *, vintage: int, geography: str, area: CensusArea
    ) -> pd.DataFrame:
        """Long frame of counts; ``variable`` is the canonical code in both years."""
        if len(variables) >= MAX_VARIABLES:
            raise ConfigError(f"at most {MAX_VARIABLES - 1} decennial variables per dataset")
        url = self.dataset_url(vintage, "decennial")
        codes = {name: decennial_code(code, vintage) for name, code in variables.items()}
        frames = []
        for level, where in geography_queries(geography, area):
            rows = self._get_json(url, {"get": ",".join(["NAME", *codes.values()]), **where})
            wide = _frame(rows)
            geoid = _geoid(wide, level)
            for name, code in variables.items():
                frames.append(
                    pd.DataFrame(
                        {
                            "geoid": geoid,
                            "name": wide["NAME"],
                            "table_id": code.split("_")[0],
                            "variable": code,
                            "label": name,
                            "value": pd.to_numeric(wide[codes[name]]).astype("int64"),
                        }
                    )
                )
        return _typed(pd.concat(frames, ignore_index=True)[DECENNIAL_COLUMNS])
