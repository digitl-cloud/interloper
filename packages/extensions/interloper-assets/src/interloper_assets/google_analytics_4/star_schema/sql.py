"""BigQuery SQL fragments of the GA4 star schema, ported from the GA4 Dataform template (ga4_core 0.8.0).

Every value that comes from configuration (a parameter name, a property id)
goes through `literal`, so the SQL stays valid whatever the configuration holds.
"""

from __future__ import annotations

import datetime as dt
from typing import Literal

ParamType = Literal["string", "int", "float", "bool"]

TYPE_SQL: dict[str, str] = {"string": "STRING", "int": "INT64", "float": "FLOAT64"}

# A parameter or user property value as STRING, whichever field of `value` holds it.
RAW_VALUE = (
    "COALESCE(value.string_value, CAST(value.int_value AS STRING), "
    "CAST(value.double_value AS STRING), CAST(value.float_value AS STRING))"
)
BOOL_VALUES = "('1','0','true','false','True','False')"

# GA4 standard event parameters promoted to a column of their own name in every property (tier 1).
PROMOTED_PARAMS: tuple[tuple[str, ParamType], ...] = (
    ("ga_session_id", "int"),
    ("ga_session_number", "int"),
    ("page_location", "string"),
    ("page_referrer", "string"),
    ("page_title", "string"),
    ("session_engaged", "int"),
    ("engagement_time_msec", "int"),
    ("firebase_screen", "string"),
    ("firebase_screen_class", "string"),
    ("search_term", "string"),
    ("percent_scrolled", "int"),
    ("link_url", "string"),
    ("link_domain", "string"),
    ("outbound", "string"),
    ("file_name", "string"),
    ("file_extension", "string"),
    ("video_title", "string"),
    ("video_percent", "int"),
    ("method", "string"),
    ("content_type", "string"),
    ("currency", "string"),
    ("coupon", "string"),
    ("payment_type", "string"),
    ("shipping_tier", "string"),
    ("traffic_type", "string"),
)

# Export records fact_events copies unchanged.
RECORDS = (
    "device",
    "geo",
    "app_info",
    "ecommerce",
    "items",
    "session_traffic_source_last_click",
    "collected_traffic_source",
    "traffic_source",
    "privacy_info",
)
TRAILING_RECORDS = ("user_ltv", "publisher", "event_dimensions")


def literal(value: str) -> str:
    """A BigQuery string literal, escaped.

    Args:
        value: Any text.

    Returns:
        The quoted literal.
    """
    escaped = value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r")
    return f"'{escaped}'"


def param_value(name: str, kind: ParamType, collection: str) -> str:
    """One parameter's value, cast to its column type, out of ``event_params`` or ``user_properties``.

    Args:
        name: The parameter key.
        kind: The column type.
        collection: ``event_params`` or ``user_properties``.

    Returns:
        A scalar subquery, NULL when the key is missing or its value does not fit the type.
    """
    expr = f"{RAW_VALUE} IN ('1','true','True')" if kind == "bool" else f"SAFE_CAST({RAW_VALUE} AS {TYPE_SQL[kind]})"
    return f"(SELECT {expr} FROM UNNEST({collection}) WHERE key = {literal(name)} LIMIT 1)"


def cast_fails(promoted: list[tuple[str, ParamType]]) -> str:
    """TRUE for an array element whose value does not fit the type of its promoted column.

    Such an element stays in the ``_extra`` array, so no value of the export is lost.

    Args:
        promoted: The promoted names and types.

    Returns:
        A boolean expression over ``key`` and ``value`` inside an UNNEST.
    """
    whens = []
    for name, kind in promoted:
        if kind == "string":
            continue
        fails = (
            f"{RAW_VALUE} IS NOT NULL AND {RAW_VALUE} NOT IN {BOOL_VALUES}"
            if kind == "bool"
            else f"{RAW_VALUE} IS NOT NULL AND SAFE_CAST({RAW_VALUE} AS {TYPE_SQL[kind]}) IS NULL"
        )
        whens.append(f"WHEN {literal(name)} THEN {fails}")
    return f"CASE key {' '.join(whens)} ELSE FALSE END" if whens else "FALSE"


def page_path(location: str, screen: str) -> str:
    """The page path of a URL: scheme, host, query and fragment removed, trailing slash dropped.

    The template's ``page_path`` UDF also URL-decodes and keeps chosen query
    parameters; the prototype does neither.

    Args:
        location: The ``page_location`` expression.
        screen: The ``firebase_screen`` expression, used for app events.

    Returns:
        A STRING expression.
    """
    path = f"REGEXP_EXTRACT(REGEXP_REPLACE({location}, r'^[a-zA-Z][a-zA-Z0-9+.-]*://[^/?#]*', ''), r'^[^?#]*')"
    return f"IF({location} IS NULL, {screen}, IFNULL(NULLIF(REGEXP_REPLACE({path}, r'/+$', ''), ''), '/'))"


def date_literal(day: dt.date) -> str:
    """A BigQuery DATE literal.

    Args:
        day: The day.

    Returns:
        ``DATE 'YYYY-MM-DD'``.
    """
    return f"DATE '{day.isoformat()}'"


def nan_to_null(expression: str) -> str:
    """NULL for a NaN amount, which would otherwise poison every SUM over it.

    Args:
        expression: A FLOAT64 expression.

    Returns:
        The expression, NULL where it is NaN.
    """
    return f"IF(IS_NAN({expression}), NULL, {expression})"


def transaction_key(alias: str) -> str:
    """property_id.transaction_id of a ``fact_events`` row; NULL when the id is NULL, '' or '(not set)'.

    GA4 sends '(not set)' often, and one shared key would merge unrelated purchases.

    Args:
        alias: The ``fact_events`` row's alias in the query.

    Returns:
        A STRING expression.
    """
    transaction_id = f"{alias}.ecommerce.transaction_id"
    return (
        f"IF({transaction_id} IS NULL OR {transaction_id} IN ('', '(not set)'), NULL, "
        f"CONCAT({alias}.property_id, '.', {transaction_id}))"
    )


# Personal data in URLs, as the template's quality.js matches it: an email address (domain starting with a
# letter, so /item@2x.png is none), a contact parameter with a value, a password or token parameter with a value.
PII_PATTERNS: dict[str, str] = {
    "email": r"[a-z0-9._%+-]+(@|%40)[a-z][a-z0-9.-]*\.[a-z]{2,}",
    "contact_param": (
        r"[?&#]((e-?mail|email_?address|first_?name|last_?name|full_?name|vorname|nachname|street)=[^&#\s]"
        r"|(phone|tel|mobile|telefon)=(\+|%2b|00|0)?[0-9][0-9 ()./%-]{5,})"
    ),
    "credential": r"[?&#](password|pwd|passwort|access_token|id_token|refresh_token)=[^&#\s]",
}
# A mailto: target is the site's own contact address, not visitor data; an address in its ?cc= still counts.
PII_TEXT = (
    "LOWER(CONCAT(IFNULL(page_location, ''), ' ', IFNULL(page_referrer, ''), ' ', "
    "IFNULL(REGEXP_REPLACE(link_url, r'(?i)^mailto:[^?]*', 'mailto:'), '')))"
)
PII_MASKED_PAGE = (
    "REGEXP_REPLACE(REGEXP_REPLACE(LOWER(page_location), r'(?s)[?#].*', ''), r'[a-z0-9._%+-]+(@|%40)[a-z0-9.-]+', "
    "'<email>')"
)


def pii_hit(name: str) -> str:
    """Whether an event's URLs match one personal-data pattern.

    Args:
        name: A key of `PII_PATTERNS`.

    Returns:
        A BOOL expression over ``page_location``, ``page_referrer`` and ``link_url``.
    """
    return f"REGEXP_CONTAINS({PII_TEXT}, r'{PII_PATTERNS[name]}')"
