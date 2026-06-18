"""
rte_eco2mix.py
==============
Core library for extracting and normalising records from the RTE eCO2mix dataset.

The module is intentionally transport-agnostic: it operates on plain Python dicts
and can be called from the Airflow DAG, the Kafka producer, or any other ingestion
layer without modification.

Public API
----------
- ``extract_records(payload)``   : parse the raw API response envelope and return a list of raw records.
- ``normalize_record(raw, ...)`` : map a raw record to the canonical schema dict.
- ``fetch_and_normalize_records(api_url, timeout)`` : convenience helper that performs the HTTP call.
- ``parse_timestamp(value)``     : robust timestamp coercion used across the project.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from typing import Any


# Identifier used in the ``source`` column of every persisted record.
SOURCE_NAME = "rte_eco2mix"


def _validate_api_url(api_url: str) -> None:
    """Raise ``ValueError`` when *api_url* is obviously wrong.

    Guards against two common mis-configurations:
    - an empty / blank string (environment variable not set).
    - the RTE marketing homepage URL instead of the actual data endpoint.
    """
    normalized_url = api_url.strip()
    if not normalized_url:
        raise ValueError("RTE_ECO2MIX_API_URL must be set to a valid JSON endpoint.")

    if normalized_url.rstrip("/") == "https://data.rte-france.com":
        raise ValueError(
            "RTE_ECO2MIX_API_URL is still set to the RTE homepage. Set it to the actual JSON endpoint "
            "for the eCO2mix dataset before running the pipeline."
        )

# ---------------------------------------------------------------------------
# Field alias map
# ---------------------------------------------------------------------------
# The eCO2mix API has changed column names across dataset versions, and the
# OpenDataSoft endpoint may expose both French and English labels depending on
# the query.  This mapping lists every known spelling for each canonical field
# so that ``_first_present`` can resolve the correct value regardless of the
# API version in use.
FIELD_ALIASES: dict[str, tuple[str, ...]] = {
    "scope": (
        "scope",
        "region",
        "territory",
        "area",
        "zone",
        "perimetre",
        "périmètre",
        "libelle_region",
        "country",
    ),
    "observed_at": (
        "observed_at",
        "datetime",
        "date_heure",
        "date",
        "timestamp",
        "time",
        "period",
        "periode",
        "start_date",
        "start_datetime",
        "updated_at",
        "last_updated",
        "record_timestamp",
    ),
    "consumption_mw": (
        "consumption_mw",
        "consumption",
        "consommation",
        "consommation_mw",
        "load_mw",
        "power_consumption",
    ),
    "production_total_mw": (
        "production_total_mw",
        "production_total",
        "total_production",
        "production",
        "power_production",
    ),
    "nuclear_mw": (
        "nuclear_mw",
        "nuclear",
        "nucleaire",
        "production_nucleaire",
        "production_nuclear",
    ),
    "solar_mw": ("solar_mw", "solar", "solaire", "production_solaire"),
    "wind_mw": ("wind_mw", "wind", "eolien", "production_eolienne", "production_eolien"),
    "hydro_mw": ("hydro_mw", "hydro", "hydraulique", "production_hydraulique", "production_water"),
    "bioenergy_mw": (
        "bioenergy_mw",
        "bioenergy",
        "bioenergies",
        "production_bioenergies",
        "production_bioenergie",
    ),
    "thermal_mw": ("thermal_mw", "thermal", "thermique", "production_thermique"),
    "fossil_mw": ("fossil_mw", "fossil", "fioul", "gaz", "charbon", "production_fossile"),
    "co2_intensity_g_per_kwh": (
        "co2_intensity_g_per_kwh",
        "co2_intensity",
        "co2",
        "co2_g_kwh",
        "co2_g_per_kwh",
        "taux_co2",
        "carbon_intensity",
    ),
    "renewable_share_pct": ("renewable_share_pct", "share_renewable", "renewable_share"),
}


def _first_present(mapping: dict[str, Any], names: tuple[str, ...]) -> Any:
    """Return the first non-empty value whose key appears in *names*.

    Iterates *names* in order so that canonical spellings (listed first) take
    precedence over legacy aliases.  Returns ``None`` when none of the keys
    are present or all matched values are falsy (``None``, ``""``, ``[]``).
    """
    for name in names:
        if name in mapping and mapping[name] not in (None, "", []):
            return mapping[name]
    return None


def _coerce_number(value: Any) -> float | None:
    """Coerce *value* to a ``float``, returning ``None`` when conversion fails.

    Handles the variety of representations found in the API response:
    - ``int`` / ``float``  : cast directly.
    - ``bool``             : convert to 0.0 / 1.0 (avoids ``isinstance(True, int)`` pitfall).
    - ``str``              : strip whitespace, normalise decimal separator, then parse.
    - Anything else        : return ``None``.
    """
    if value is None or value == "":
        return None

    if isinstance(value, bool):
        return float(int(value))

    if isinstance(value, (int, float)):
        return float(value)

    if isinstance(value, str):
        cleaned_value = value.strip().replace(" ", "").replace(",", ".")
        if not cleaned_value:
            return None

        try:
            return float(cleaned_value)
        except ValueError:
            return None

    return None


def parse_timestamp(value: Any) -> datetime | None:
    """Parse *value* into a timezone-aware ``datetime``.

    Accepts a wide range of input types to cope with the various representations
    returned by different API versions:

    - ``datetime``   : attach UTC timezone if naive.
    - ``date``       : promote to midnight UTC.
    - ``int/float``  : treat as a Unix timestamp (milliseconds if > 10^10).
    - ``str``        : try ISO-8601 first, then a set of common format strings.

    Returns ``None`` when the input cannot be interpreted as a timestamp.
    """
    if value is None or value == "":
        return None

    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)

    if isinstance(value, date):
        return datetime(value.year, value.month, value.day, tzinfo=timezone.utc)

    if isinstance(value, (int, float)):
        numeric_value = float(value)
        # Values larger than 10^10 are almost certainly millisecond timestamps.
        if numeric_value > 10_000_000_000:
            numeric_value /= 1000.0
        return datetime.fromtimestamp(numeric_value, tz=timezone.utc)

    if isinstance(value, str):
        text_value = value.strip()
        if not text_value:
            return None

        normalized_value = text_value.replace("Z", "+00:00")
        try:
            parsed = datetime.fromisoformat(normalized_value)
        except ValueError:
            for date_format in (
                "%Y-%m-%d %H:%M:%S",
                "%Y-%m-%d %H:%M",
                "%Y-%m-%dT%H:%M:%S",
                "%Y-%m-%dT%H:%M",
            ):
                try:
                    parsed = datetime.strptime(text_value, date_format)
                    break
                except ValueError:
                    parsed = None
            if parsed is None:
                return None

        return parsed if parsed.tzinfo is not None else parsed.replace(tzinfo=timezone.utc)

    return None


def _extract_record_fields(raw_record: Any) -> dict[str, Any]:
    """Unwrap the fields dict from a raw API record.

    The OpenDataSoft API wraps actual field values under a ``fields`` key at
    various nesting levels depending on the API version:

    - v1 style : ``{"fields": {...}}``
    - v2 style : ``{"record": {"fields": {...}}}``
    - flat     : the record itself is the fields dict.

    Returns the innermost fields dict, or an empty dict when the input is not
    a recognised structure.
    """
    if not isinstance(raw_record, dict):
        return {}

    if isinstance(raw_record.get("fields"), dict):
        return raw_record["fields"]

    record_payload = raw_record.get("record")
    if isinstance(record_payload, dict) and isinstance(record_payload.get("fields"), dict):
        return record_payload["fields"]

    return raw_record


def extract_records(payload: Any) -> list[dict[str, Any]]:
    """Extract the list of raw record dicts from an API response payload.

    Supports several envelope shapes returned by different endpoint versions:

    - Plain list          : the payload itself is the records list.
    - ``{"results": [...]}``  : OpenDataSoft Explore API v2.
    - ``{"records": [...]}``  : OpenDataSoft Explore API v1.
    - ``{"data": {"records": [...] }}`` / ``{"data": {"stations": [...]}}``
    - ``{"data": [...]}``  : generic data wrapper.

    Returns a list of dicts (records that are not dicts are silently dropped).
    """
    if isinstance(payload, list):
        return [record for record in payload if isinstance(record, dict)]

    if not isinstance(payload, dict):
        return []

    candidates = [
        payload.get("results"),
        payload.get("records"),
        # OpenDataSoft v1 nested under data.records or data.stations
        payload.get("data", {}).get("records") if isinstance(payload.get("data"), dict) else None,
        payload.get("data", {}).get("stations") if isinstance(payload.get("data"), dict) else None,
        payload.get("data"),
    ]

    for candidate in candidates:
        if isinstance(candidate, list):
            return [record for record in candidate if isinstance(record, dict)]

    return []


def normalize_record(raw_record: dict[str, Any], *, source_url: str | None = None, fetched_at: datetime | None = None) -> dict[str, Any] | None:
    """Map a raw API record to the canonical grid-status schema.

    Parameters
    ----------
    raw_record:
        A single record dict as returned by the API (possibly nested inside an
        envelope — ``_extract_record_fields`` handles the unwrapping).
    source_url:
        The URL that was called to obtain this record.  Stored as provenance.
    fetched_at:
        The UTC timestamp at which the API response was received.  Defaults to
        ``datetime.now(utc)`` when not supplied.

    Returns
    -------
    dict
        Canonical record ready for insertion into ``grid_status_staging``, or
        ``None`` when the record lacks a parseable ``observed_at`` value (which
        makes the row unusable for time-series analysis).
    """
    record = _extract_record_fields(raw_record)

    observed_at = parse_timestamp(_first_present(record, FIELD_ALIASES["observed_at"]))
    if observed_at is None:
        # A record without a timestamp cannot be placed on the time series — skip it.
        return None

    scope = _first_present(record, FIELD_ALIASES["scope"])
    if scope is None:
        # Default to national scope when no region identifier is present.
        scope = "France"

    # Resolve every numeric metric through the alias map, coercing to float.
    numeric_fields = {
        field_name: _coerce_number(_first_present(record, aliases))
        for field_name, aliases in FIELD_ALIASES.items()
        if field_name not in {"scope", "observed_at"}
    }

    renewable_components = [
        numeric_fields.get("solar_mw"),
        numeric_fields.get("wind_mw"),
        numeric_fields.get("hydro_mw"),
        numeric_fields.get("bioenergy_mw"),
    ]
    # Sum only the components that are actually present; ignore nulls.
    renewable_mw = sum(component for component in renewable_components if component is not None)
    production_total_mw = numeric_fields.get("production_total_mw")
    if production_total_mw is None:
        # Fall back to summing individual source values when the API does not
        # provide an explicit total production figure.
        production_total_mw = sum(
            component
            for component in (
                numeric_fields.get("nuclear_mw"),
                numeric_fields.get("solar_mw"),
                numeric_fields.get("wind_mw"),
                numeric_fields.get("hydro_mw"),
                numeric_fields.get("bioenergy_mw"),
                numeric_fields.get("thermal_mw"),
                numeric_fields.get("fossil_mw"),
            )
            if component is not None
        ) or None

    renewable_share_pct = numeric_fields.get("renewable_share_pct")
    if renewable_share_pct is None and production_total_mw not in (None, 0):
        # Derive renewable share from the summed renewable components when the
        # API does not include a pre-computed percentage.
        renewable_share_pct = renewable_mw / production_total_mw * 100

    co2_intensity_g_per_kwh = numeric_fields.get("co2_intensity_g_per_kwh")
    if co2_intensity_g_per_kwh is None:
        # Some API versions expose per-technology CO2 contribution (tco_*)
        # rather than an aggregated intensity.  Sum them as a proxy value.
        co2_proxy_fields = (
            "tco_thermique",
            "tco_nucleaire",
            "tco_eolien",
            "tco_solaire",
            "tco_hydraulique",
            "tco_bioenergies",
        )
        co2_proxy_values = [
            _coerce_number(_first_present(record, (field_name,))) for field_name in co2_proxy_fields
        ]
        co2_proxy_total = sum(value for value in co2_proxy_values if value is not None)
        co2_intensity_g_per_kwh = co2_proxy_total if co2_proxy_total > 0 else None

    # Build a deterministic composite key from scope and observation timestamp
    # so that duplicate API reads produce the same key and can be upserted safely.
    reading_key = f"{scope}:{observed_at.isoformat()}"

    return {
        "source": SOURCE_NAME,
        "source_url": source_url,
        "fetched_at": fetched_at.isoformat() if fetched_at is not None else datetime.now(timezone.utc).isoformat(),
        "reading_key": reading_key,
        "scope": str(scope),
        "observed_at": observed_at.isoformat(),
        "consumption_mw": numeric_fields.get("consumption_mw"),
        "production_total_mw": production_total_mw,
        "nuclear_mw": numeric_fields.get("nuclear_mw"),
        "solar_mw": numeric_fields.get("solar_mw"),
        "wind_mw": numeric_fields.get("wind_mw"),
        "hydro_mw": numeric_fields.get("hydro_mw"),
        "bioenergy_mw": numeric_fields.get("bioenergy_mw"),
        "thermal_mw": numeric_fields.get("thermal_mw"),
        "fossil_mw": numeric_fields.get("fossil_mw"),
        "co2_intensity_g_per_kwh": co2_intensity_g_per_kwh,
        "renewable_share_pct": renewable_share_pct,
        "payload": raw_record,
    }


def fetch_and_normalize_records(api_url: str, timeout_seconds: int) -> list[dict[str, Any]]:
    """Fetch records from *api_url* and return them in the canonical schema.

    This is a convenience wrapper used by the Kafka producer.  The Airflow DAG
    calls ``extract_records`` and ``normalize_record`` directly so that the HTTP
    response can be passed through XCom separately.

    Raises
    ------
    ValueError
        When *api_url* fails the basic sanity checks in ``_validate_api_url``.
    RuntimeError
        When the server returns a non-JSON content type.
    requests.HTTPError
        When the server returns a 4xx/5xx status code.
    """
    import requests

    _validate_api_url(api_url)

    response = requests.get(api_url, timeout=timeout_seconds)
    response.raise_for_status()

    content_type = response.headers.get("content-type", "")
    if "json" not in content_type.lower():
        raise RuntimeError(
            f"Expected a JSON response from {api_url}, but received content type {content_type!r}."
        )

    payload = response.json()
    fetched_at = datetime.now(timezone.utc)
    records = []
    for raw_record in extract_records(payload):
        normalized_record = normalize_record(raw_record, source_url=api_url, fetched_at=fetched_at)
        if normalized_record is not None:
            records.append(normalized_record)

    return records