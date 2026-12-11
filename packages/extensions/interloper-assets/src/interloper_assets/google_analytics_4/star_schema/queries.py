"""The BigQuery SQL of each GA4 star schema table, ported from the GA4 Dataform template (ga4_core 0.8.0).

Each function returns the rows of one table for one day (or the whole
table, for the unpartitioned ones), reading only its declared inputs.
"""

from __future__ import annotations

import datetime as dt

from interloper.errors import ConfigError

from interloper_assets.google_analytics_4.star_schema.sql import (
    PII_MASKED_PAGE,
    PROMOTED_PARAMS,
    RECORDS,
    TRAILING_RECORDS,
    ParamType,
    cast_fails,
    date_literal,
    literal,
    nan_to_null,
    page_path,
    param_value,
    pii_hit,
    transaction_key,
)


def fact_events_sql(
    events: str,
    property_id: str,
    day: dt.date,
    timezone: str | None,
    event_parameters: list[tuple[str, ParamType]],
    user_properties: list[tuple[str, ParamType]],
) -> str:
    """The rows of ``fact_events`` for one day, read from that day's export shard only.

    Exact duplicate export rows are kept once; distinct rows sharing the
    event key string get an ordinal, so ``event_key`` is unique.

    Args:
        events: The export's wildcard table, qualified.
        property_id: The GA4 property.
        day: The shard's day.
        timezone: The property's time zone, or ``None``.
        event_parameters: Event parameters promoted to ``ep_`` columns.
        user_properties: User properties promoted to ``up_`` columns.

    Returns:
        BigQuery SQL.

    Raises:
        ConfigError: If a configured event parameter is already a standard column.
    """
    pid = literal(property_id)
    standard = {name for name, _ in PROMOTED_PARAMS}
    clashes = sorted(standard.intersection(name for name, _ in event_parameters))
    if clashes:
        raise ConfigError(f"event_parameters already have a column of their own: {', '.join(clashes)}")
    promoted = [*PROMOTED_PARAMS, *event_parameters]
    not_promoted = ", ".join(literal(name) for name, _ in promoted)
    params = ",\n    ".join(
        f"{param_value(name, kind, 'event_params')} AS {name}"
        for name, kind in PROMOTED_PARAMS
        if name != "ga_session_id"
    )
    custom = [
        *(f"{param_value(name, kind, 'event_params')} AS ep_{name}" for name, kind in event_parameters),
        *(f"{param_value(name, kind, 'user_properties')} AS up_{name}" for name, kind in user_properties),
    ]
    user_names = ", ".join(literal(name) for name, _ in user_properties)
    user_filter = f"WHERE key NOT IN ({user_names}) OR {cast_fails(user_properties)}" if user_properties else ""
    local = (
        f"DATETIME(TIMESTAMP_MICROS(event_timestamp), {literal(timezone)})" if timezone else "CAST(NULL AS DATETIME)"
    )
    key_string = (
        f"CONCAT({pid}, '|', stream_id, '|', IFNULL(user_pseudo_id, ''), '|', CAST(event_timestamp AS STRING), '|', "
        "event_name, '|', IFNULL(CAST(batch_page_id AS STRING), ''), '|', "
        "IFNULL(CAST(batch_ordering_id AS STRING), ''), '|', IFNULL(CAST(batch_event_index AS STRING), ''))"
    )
    promoted_columns = ",\n  ".join(name for name, _ in PROMOTED_PARAMS)
    custom_columns = "".join(f",\n  {column.rsplit(' AS ', 1)[1]}" for column in custom)
    custom_derived = "".join(f",\n    {column}" for column in custom)
    return f"""WITH
raw AS (
  SELECT
    PARSE_DATE('%Y%m%d', _TABLE_SUFFIX) AS shard_date,
    t.* EXCEPT (event_date),
    {param_value("ga_session_id", "int", "event_params")} AS ga_session_id,
    FARM_FINGERPRINT(TO_JSON_STRING(t)) AS row_fp
  FROM {events} AS t
  WHERE _TABLE_SUFFIX = '{day:%Y%m%d}'
),
distinct_rows AS (
  SELECT * FROM raw WHERE TRUE QUALIFY ROW_NUMBER() OVER (PARTITION BY row_fp) = 1
),
keyed AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY event_key_string ORDER BY row_fp) AS key_ordinal
  FROM (SELECT *, {key_string} AS event_key_string FROM distinct_rows)
),
derived AS (
  SELECT
    keyed.*,
    {params}{custom_derived}
  FROM keyed
)
SELECT
  {pid} AS property_id,
  stream_id,
  platform,
  shard_date AS event_date,
  TIMESTAMP_MICROS(event_timestamp) AS event_at,
  {local} AS event_at_local,
  event_name,
  IF(key_ordinal = 1, FARM_FINGERPRINT(event_key_string),
    FARM_FINGERPRINT(CONCAT(event_key_string, '|', CAST(key_ordinal AS STRING)))) AS event_key,
  IF(ga_session_id IS NULL OR user_pseudo_id IS NULL, NULL,
    CONCAT({pid}, '.', stream_id, '.', user_pseudo_id, '.', CAST(ga_session_id AS STRING))) AS session_key,
  CONCAT({pid}, '.', user_pseudo_id) AS user_key,
  user_pseudo_id,
  user_id,
  TIMESTAMP_MICROS(user_first_touch_timestamp) AS user_first_touch_at,
  {promoted_columns},
  {page_path("page_location", "firebase_screen")} AS page_path,
  {", ".join(RECORDS)},
  batch_page_id,
  batch_ordering_id,
  batch_event_index,
  event_value_in_usd,
  is_active_user,
  TIMESTAMP_MICROS(event_previous_timestamp) AS event_previous_at,
  TIMESTAMP_MICROS(event_original_occurrence_timestamp) AS event_original_occurrence_at,
  event_server_timestamp_offset,
  event_bundle_sequence_id,
  {", ".join(TRAILING_RECORDS)},
  ARRAY(
    SELECT AS STRUCT key, value.string_value, value.int_value,
      COALESCE(value.double_value, value.float_value) AS double_value
    FROM UNNEST(event_params)
    WHERE key NOT IN ({not_promoted}) OR {cast_fails(promoted)}
  ) AS event_params_extra,
  ARRAY(
    SELECT AS STRUCT key, value.string_value, value.int_value,
      COALESCE(value.double_value, value.float_value) AS double_value, value.set_timestamp_micros
    FROM UNNEST(user_properties)
    {user_filter}
  ) AS user_properties_extra{custom_columns}
FROM derived"""


# The fields of the last-click record the traffic columns read (as template 0.10.0): reading these leaves
# instead of the whole record cuts the scan; a record counts as present when any of them is set.
LAST_CLICK_FIELDS = (
    ("cross_source", "cross_channel_campaign.source"),
    ("cross_medium", "cross_channel_campaign.medium"),
    ("cross_campaign", "cross_channel_campaign.campaign_name"),
    ("cross_campaign_id", "cross_channel_campaign.campaign_id"),
    ("default_channel_group", "cross_channel_campaign.default_channel_group"),
    ("primary_channel_group", "cross_channel_campaign.primary_channel_group"),
    ("manual_source", "manual_campaign.source"),
    ("manual_medium", "manual_campaign.medium"),
    ("manual_campaign", "manual_campaign.campaign_name"),
    ("manual_campaign_id", "manual_campaign.campaign_id"),
    ("manual_content", "manual_campaign.content"),
    ("google_ads_campaign_id", "google_ads_campaign.campaign_id"),
    ("google_ads_campaign_name", "google_ads_campaign.campaign_name"),
    ("cm360_placement_id", "cm360_campaign.placement_id"),
)


def fact_sessions_sql(fact_events: str, day: dt.date, timezone: str | None) -> str:
    """The rows of ``fact_sessions`` for one day: sessions that start on it.

    Reads ``fact_events`` on the day and the next, so a session crossing
    midnight is whole, and the session keys of the day before: a session with
    an event on the day before, or whose ``ga_session_id`` (its start, in Unix
    seconds) falls before the day in the property's time zone, started
    earlier and has its row there, so it is left out here and never gets a
    second one. As in the template, events of a session more than one
    midnight after its start are not counted. The traffic columns read only
    the fields of the last-click record they use; the whole record comes from
    the session's first ``session_start`` event (template 0.10.0).

    Args:
        fact_events: The property's ``fact_events`` table, qualified.
        day: The session start day being built.
        timezone: The property's time zone; without it the ``ga_session_id`` rule is not applied.

    Returns:
        BigQuery SQL.
    """
    first, second = date_literal(day), date_literal(day + dt.timedelta(days=1))
    before = date_literal(day - dt.timedelta(days=1))
    started_before = (
        f"\n    OR DATE(TIMESTAMP_SECONDS(ga_session_id), {literal(timezone)}) < {first}" if timezone else ""
    )
    fields = ",\n      ".join(f"lc.{path} AS {name}" for name, path in LAST_CLICK_FIELDS)
    present = " OR ".join(f"lc.{path} IS NOT NULL" for _, path in LAST_CLICK_FIELDS)
    return f"""WITH
earlier AS (
  SELECT DISTINCT session_key FROM {fact_events}
  WHERE event_date = {before} AND session_key IS NOT NULL
),
ev AS (
  SELECT
    property_id, session_key, user_key, user_pseudo_id, user_id, platform, event_date, event_at, event_key,
    event_name, device, geo, app_info, page_path, page_location, engagement_time_msec, session_engaged,
    ecommerce, ga_session_id, collected_traffic_source,
    IF({present.replace("lc.", "session_traffic_source_last_click.")}, STRUCT(
      {fields.replace("lc.", "session_traffic_source_last_click.")}), NULL) AS lc
  FROM {fact_events}
  WHERE event_date IN ({first}, {second}) AND session_key IS NOT NULL
),
started_earlier AS (
  SELECT DISTINCT session_key FROM ev
  WHERE session_key IN (SELECT session_key FROM earlier){started_before}
),
start_record AS (
  SELECT session_key,
    ARRAY_AGG(session_traffic_source_last_click IGNORE NULLS ORDER BY event_at, event_key LIMIT 1)[SAFE_OFFSET(0)]
      AS record
  FROM {fact_events}
  WHERE event_date IN ({first}, {second}) AND event_name = 'session_start' AND session_key IS NOT NULL
  GROUP BY session_key
),
tx AS (
  SELECT session_key, transaction_id,
    ARRAY_AGG(revenue ORDER BY event_at, event_key LIMIT 1)[OFFSET(0)] AS revenue
  FROM (
    SELECT session_key, event_at, event_key, ecommerce.purchase_revenue AS revenue,
      NULLIF(NULLIF(ecommerce.transaction_id, ''), '(not set)') AS transaction_id
    FROM ev WHERE event_name = 'purchase'
  )
  WHERE transaction_id IS NOT NULL
  GROUP BY session_key, transaction_id
),
tx_session AS (
  SELECT session_key, COUNT(*) AS transactions, SUM({nan_to_null("revenue")}) AS revenue
  FROM tx GROUP BY session_key
),
agg AS (
  SELECT
    property_id,
    session_key,
    ANY_VALUE(user_key) AS user_key,
    ANY_VALUE(user_pseudo_id) AS user_pseudo_id,
    MIN(event_date) AS session_start_date,
    MIN(event_at) AS session_start_at,
    MAX(event_at) AS session_end_at,
    ARRAY_AGG(STRUCT(user_id, platform, device.category AS device_category, geo.country AS country,
      app_info.version AS app_version, device.operating_system AS operating_system,
      COALESCE(device.web_info.browser, device.browser) AS browser, collected_traffic_source)
      ORDER BY event_at, event_key LIMIT 1)[OFFSET(0)] AS first_event,
    ARRAY_AGG(user_id IGNORE NULLS ORDER BY event_at DESC, event_key DESC LIMIT 1)[SAFE_OFFSET(0)] AS last_user_id,
    ARRAY_AGG(IF(event_name IN ('page_view', 'screen_view'), STRUCT(page_path, page_location), NULL)
      IGNORE NULLS ORDER BY event_at, event_key LIMIT 1)[SAFE_OFFSET(0)] AS landing,
    ARRAY_AGG(IF(event_name IN ('page_view', 'screen_view'), page_path, NULL)
      IGNORE NULLS ORDER BY event_at DESC, event_key DESC LIMIT 1)[SAFE_OFFSET(0)] AS exit_page_path,
    COUNTIF(event_name = 'page_view') AS page_views,
    COUNTIF(event_name = 'screen_view') AS screen_views,
    SUM(engagement_time_msec) AS engagement_time_msec,
    IFNULL(MAX(session_engaged) = 1, FALSE) AS is_engaged,
    ARRAY_AGG(lc IGNORE NULLS ORDER BY event_at, event_key LIMIT 1)[SAFE_OFFSET(0)] AS last_click,
    COUNTIF(event_name = 'purchase') AS purchases
  FROM ev
  WHERE session_key NOT IN (SELECT session_key FROM started_earlier)
  GROUP BY property_id, session_key
  HAVING MIN(event_date) = {first}
)
SELECT
  property_id,
  session_key,
  user_key,
  user_pseudo_id,
  session_start_date,
  session_start_at,
  session_end_at,
  TIMESTAMP_DIFF(session_end_at, session_start_at, SECOND) AS duration_sec,
  first_event.user_id AS first_user_id,
  last_user_id,
  first_event.platform AS platform,
  first_event.device_category AS device_category,
  first_event.country AS country,
  first_event.app_version AS app_version,
  engagement_time_msec,
  first_event.operating_system AS operating_system,
  first_event.browser AS browser,
  landing.page_path AS landing_page_path,
  landing.page_location AS landing_page_location,
  exit_page_path,
  page_views,
  screen_views,
  is_engaged,
  IFNULL(IF(last_click IS NULL, first_event.collected_traffic_source.manual_source,
    COALESCE(last_click.cross_source, last_click.manual_source)), '(direct)') AS source,
  IFNULL(IF(last_click IS NULL, first_event.collected_traffic_source.manual_medium,
    COALESCE(last_click.cross_medium, last_click.manual_medium)), '(none)') AS medium,
  IFNULL(IF(last_click IS NULL, first_event.collected_traffic_source.manual_campaign_name,
    COALESCE(last_click.cross_campaign, last_click.manual_campaign)), '(not set)') AS campaign,
  IF(last_click IS NULL, first_event.collected_traffic_source.manual_campaign_id,
    COALESCE(last_click.cross_campaign_id, last_click.manual_campaign_id)) AS campaign_id,
  last_click.default_channel_group,
  last_click.primary_channel_group,
  last_click.google_ads_campaign_id,
  last_click.google_ads_campaign_name,
  IF(last_click IS NULL, first_event.collected_traffic_source.manual_content, last_click.manual_content)
    AS manual_content,
  start_record.record AS session_traffic_source_last_click,
  purchases,
  IFNULL(tx.transactions, 0) AS transactions,
  IFNULL(tx.revenue, 0) AS revenue
FROM agg
LEFT JOIN tx_session AS tx USING (session_key)
LEFT JOIN start_record USING (session_key)"""


def fact_page_views_sql(fact_events: str, day: dt.date) -> str:
    """The rows of ``fact_page_views`` for one day, ordered within their whole session.

    Reads the page views of ``fact_events`` from the day before to the day
    after, so a session crossing midnight on either side keeps its order and
    its entrance, exit, previous and next page are right; writes the page
    views of the day only.

    Args:
        fact_events: The property's ``fact_events`` table, qualified.
        day: The day being built.

    Returns:
        BigQuery SQL.
    """
    days = ", ".join(date_literal(day + dt.timedelta(days=offset)) for offset in (-1, 0, 1))
    return f"""WITH
pv AS (
  SELECT property_id, event_key, session_key, event_date, event_at, page_path, page_location, page_title
  FROM {fact_events}
  WHERE event_date IN ({days}) AND event_name IN ('page_view', 'screen_view')
),
ordered AS (
  SELECT *,
    LAG(page_path) OVER w AS prev_path,
    LEAD(page_path) OVER w AS next_path,
    ROW_NUMBER() OVER w AS pv_index,
    COUNT(*) OVER (PARTITION BY session_key) AS pv_count
  FROM pv
  WINDOW w AS (PARTITION BY session_key ORDER BY event_at, event_key)
)
SELECT
  property_id,
  event_key,
  session_key,
  event_date,
  event_at,
  page_path,
  page_location,
  page_title,
  IF(session_key IS NULL, NULL, IF(pv_index = 1, '(entrance)', prev_path)) AS prev_page_path,
  IF(session_key IS NULL, NULL, IF(pv_index = pv_count, '(exit)', next_path)) AS next_page_path,
  IF(session_key IS NULL, NULL, pv_index = 1) AS is_entrance,
  IF(session_key IS NULL, NULL, pv_index = pv_count) AS is_exit
FROM ordered
WHERE event_date = {date_literal(day)}"""


def fact_items_sql(fact_events: str, day: dt.date) -> str:
    """The rows of ``fact_items`` for one day: one per event and entry of its items array.

    Args:
        fact_events: The property's ``fact_events`` table, qualified.
        day: The day being built.

    Returns:
        BigQuery SQL.
    """
    return f"""SELECT
  e.property_id,
  e.event_key,
  e.session_key,
  {transaction_key("e")} AS transaction_key,
  e.event_date,
  e.event_name,
  item_index,
  it.item_id,
  it.item_name,
  it.item_brand,
  it.item_variant,
  it.item_category,
  it.item_category2,
  it.item_category3,
  it.item_category4,
  it.item_category5,
  it.item_list_id,
  it.item_list_name,
  it.item_list_index,
  it.price,
  it.quantity,
  it.item_revenue,
  it.item_refund,
  it.coupon,
  it.affiliation,
  it.location_id,
  it.promotion_id,
  it.promotion_name,
  it.creative_name,
  it.creative_slot,
  e.currency,
  it.item_params
FROM {fact_events} AS e, UNNEST(e.items) AS it WITH OFFSET AS item_index
WHERE e.event_date = {date_literal(day)}"""


def fact_transactions_sql(fact_events: str, day: dt.date, window: int, stored: str | None) -> str:
    """The rows of ``fact_transactions`` for one day: the transactions whose first purchase is on it.

    A transaction id sent again keeps the day of its first purchase, as in the
    template: a key already stored on an earlier day of the table itself, or
    bought in the ``window`` days before, opens no row here, so
    ``transaction_key`` is unique over all history when days are built in
    order. The purchases ``window`` days after count in the diagnostics.
    Refunds are not on the row: they are events of their own day, in
    ``fact_refunds``, joined on ``transaction_key``.

    Args:
        fact_events: The property's ``fact_events`` table, qualified.
        day: The day being built.
        window: The days of purchases read before and after it.
        stored: The table itself, qualified, or ``None`` before its first build.

    Returns:
        BigQuery SQL.
    """
    first, last = day - dt.timedelta(days=window), day + dt.timedelta(days=window)
    earlier = (
        f"\n  AND transaction_key NOT IN (SELECT transaction_key FROM {stored} "
        f"WHERE transaction_date < {date_literal(day)} AND transaction_key IS NOT NULL)"
        if stored
        else ""
    )
    return f"""WITH
p AS (
  SELECT * FROM (
    SELECT property_id, event_key, event_date, event_at, session_key, user_pseudo_id, user_id,
      ecommerce, items, currency, coupon, payment_type, shipping_tier,
      (SELECT string_value FROM UNNEST(event_params_extra) WHERE key = 'affiliation' LIMIT 1) AS affiliation,
      {transaction_key("fe")} AS transaction_key
    FROM {fact_events} AS fe
    WHERE event_date BETWEEN {date_literal(first)} AND {date_literal(last)} AND event_name = 'purchase'
  )
  WHERE transaction_key IS NOT NULL
),
purchases AS (
  SELECT
    transaction_key,
    ANY_VALUE(property_id) AS property_id,
    ARRAY_AGG(STRUCT(ecommerce.transaction_id AS transaction_id, event_date AS transaction_date,
      event_at AS first_purchase_at, session_key, user_pseudo_id, user_id,
      {nan_to_null("ecommerce.purchase_revenue")} AS revenue,
      {nan_to_null("ecommerce.purchase_revenue_in_usd")} AS revenue_in_usd,
      {nan_to_null("ecommerce.tax_value")} AS tax, {nan_to_null("ecommerce.shipping_value")} AS shipping,
      currency, coupon, affiliation, payment_type, shipping_tier, IFNULL(ARRAY_LENGTH(items), 0) AS item_count)
      ORDER BY event_at, event_key LIMIT 1)[OFFSET(0)] AS first,
    COUNT(*) AS purchase_event_count,
    COUNT(DISTINCT user_pseudo_id) AS distinct_users,
    COUNT(DISTINCT session_key) AS distinct_sessions,
    COUNT(DISTINCT event_at) AS distinct_timestamps
  FROM p
  GROUP BY transaction_key
)
SELECT
  property_id,
  transaction_key,
  first.transaction_id,
  first.transaction_date,
  first.first_purchase_at,
  first.session_key,
  first.user_pseudo_id,
  first.user_id,
  first.revenue,
  first.revenue_in_usd,
  first.tax,
  first.shipping,
  first.currency,
  first.coupon,
  first.affiliation,
  first.payment_type,
  first.shipping_tier,
  first.item_count,
  purchase_event_count,
  distinct_users,
  distinct_sessions,
  distinct_timestamps
FROM purchases
WHERE first.transaction_date = {date_literal(day)}{earlier}"""


def fact_refunds_sql(fact_events: str, day: dt.date) -> str:
    """The rows of ``fact_refunds`` for one day: one per refund event that names a transaction.

    Args:
        fact_events: The property's ``fact_events`` table, qualified.
        day: The day being built.

    Returns:
        BigQuery SQL.
    """
    return f"""SELECT
  property_id,
  {transaction_key("fe")} AS transaction_key,
  ecommerce.transaction_id AS transaction_id,
  event_key,
  event_date,
  event_at,
  session_key,
  user_pseudo_id,
  user_id,
  {nan_to_null("ecommerce.refund_value")} AS refund_value,
  {nan_to_null("ecommerce.refund_value_in_usd")} AS refund_value_in_usd,
  currency,
  IFNULL(ARRAY_LENGTH(items), 0) AS item_count
FROM {fact_events} AS fe
WHERE event_date = {date_literal(day)} AND event_name = 'refund' AND {transaction_key("fe")} IS NOT NULL"""


def dim_users_sql(fact_events: str, stored: str | None, days: list[dt.date] | None, timezone: str | None) -> str:
    """Every user of the property: the stored table merged with the users of the days of ``fact_events`` that changed.

    The template (0.11.0) inserts new users into their first-touch partition.
    Here the table is rewritten whole from its own rows plus the users of
    exactly the days of ``fact_events`` modified since it was last built, of
    any age; the first build, or a forced one, reads every day. Earliest
    values win, and on a tie the newer reading, so a restated day replaces
    what was known of it; a user whose only events were removed stays, as in
    the template. ``first_touch_date`` is the date of the first touch in the
    property's time zone (UTC without one), NULL when there is no touch, it
    is before 2019 (GA4's start) or after the first event day that carries it.

    Args:
        fact_events: The property's ``fact_events`` table, qualified.
        stored: The table itself, qualified, or ``None`` when it is built from scratch.
        days: The days of ``fact_events`` to read; ``None`` reads every day.
        timezone: The property's time zone, or ``None``.

    Returns:
        BigQuery SQL.
    """
    if days is None:
        where = "user_key IS NOT NULL"
    elif days:
        where = f"user_key IS NOT NULL AND event_date IN ({', '.join(date_literal(day) for day in days)})"
    else:
        where = "FALSE"
    zone = literal(timezone or "UTC")
    seen = f"""SELECT
    property_id,
    user_key,
    user_pseudo_id,
    first_touch_at,
    IF(DATE(first_touch_at, {zone}) BETWEEN DATE '2019-01-01' AND first_touch_event_date,
      DATE(first_touch_at, {zone}), NULL) AS first_touch_date,
    first_seen_date,
    first,
    1 AS reading
  FROM (
    SELECT
      property_id,
      user_key,
      ANY_VALUE(user_pseudo_id) AS user_pseudo_id,
      MIN(user_first_touch_at) AS first_touch_at,
      MIN(IF(user_first_touch_at IS NOT NULL, event_date, NULL)) AS first_touch_event_date,
      MIN(event_date) AS first_seen_date,
      ARRAY_AGG(STRUCT(traffic_source.source AS source, traffic_source.medium AS medium,
        traffic_source.name AS campaign, user_id, platform) ORDER BY event_at, event_key LIMIT 1)[OFFSET(0)] AS first
    FROM {fact_events}
    WHERE {where}
    GROUP BY property_id, user_key
  )"""
    known = (
        f"""
  UNION ALL
  SELECT property_id, user_key, user_pseudo_id, first_touch_at, first_touch_date, first_seen_date,
    STRUCT(first_source AS source, first_medium AS medium, first_campaign AS campaign, first_user_id AS user_id,
      platform), 0 AS reading
  FROM {stored}"""
        if stored
        else ""
    )
    return f"""WITH
candidates AS (
  {seen}{known}
)
SELECT
  ANY_VALUE(property_id) AS property_id,
  user_key,
  ANY_VALUE(user_pseudo_id) AS user_pseudo_id,
  MIN(first_touch_at) AS first_touch_at,
  ARRAY_AGG(STRUCT(first_touch_date) ORDER BY first_touch_at IS NULL, first_touch_at, reading DESC LIMIT 1)[OFFSET(0)]
    .first_touch_date AS first_touch_date,
  MIN(first_seen_date) AS first_seen_date,
  ARRAY_AGG(first ORDER BY first_seen_date, reading DESC LIMIT 1)[OFFSET(0)].source AS first_source,
  ARRAY_AGG(first ORDER BY first_seen_date, reading DESC LIMIT 1)[OFFSET(0)].medium AS first_medium,
  ARRAY_AGG(first ORDER BY first_seen_date, reading DESC LIMIT 1)[OFFSET(0)].campaign AS first_campaign,
  ARRAY_AGG(first ORDER BY first_seen_date, reading DESC LIMIT 1)[OFFSET(0)].user_id AS first_user_id,
  ARRAY_AGG(first ORDER BY first_seen_date, reading DESC LIMIT 1)[OFFSET(0)].platform AS platform
FROM candidates
GROUP BY user_key"""


def dim_properties_sql(
    property_id: str, raw_dataset: str, timezone: str | None, start: dt.date | None, location: str
) -> str:
    """The one row of ``dim_properties``, from the star schema's configuration; it reads no table.

    Args:
        property_id: The GA4 property.
        raw_dataset: The project and dataset of the export.
        timezone: The configured time zone, or ``None``.
        start: The first day built, or ``None``.
        location: The project and dataset of the property's tables.

    Returns:
        BigQuery SQL.
    """
    zone = literal(timezone) if timezone else "CAST(NULL AS STRING)"
    first = date_literal(start) if start else "CAST(NULL AS DATE)"
    return (
        f"SELECT {literal(property_id)} AS property_id, {literal(raw_dataset)} AS raw_dataset, "
        f"{zone} AS timezone, {first} AS start_date, {literal(location)} AS table_location"
    )


def quality_daily_sql(fact_events: str, day: dt.date) -> str:
    """The row of ``quality_daily`` for one day: volumes and personal-data counts of ``fact_events``.

    Args:
        fact_events: The property's ``fact_events`` table, qualified.
        day: The day being built.

    Returns:
        BigQuery SQL.
    """
    hits = " OR ".join(pii_hit(name) for name in ("email", "contact_param", "credential"))
    return f"""WITH
by_name AS (
  SELECT event_name, COUNT(*) AS events
  FROM {fact_events}
  WHERE event_date = {date_literal(day)}
  GROUP BY event_name
),
distinct_counts AS (
  SELECT
    ANY_VALUE(property_id) AS property_id,
    COUNT(DISTINCT user_pseudo_id) AS users,
    COUNT(DISTINCT session_key) AS sessions,
    COUNT(DISTINCT IF(event_name = 'session_start', session_key, NULL)) AS sessions_with_start,
    COUNT(DISTINCT IF(event_name IN ('page_view', 'screen_view'), session_key, NULL)) AS sessions_with_page_view,
    COUNTIF({pii_hit("email")}) AS pii_email_events,
    COUNTIF({pii_hit("contact_param")}) AS pii_contact_param_events,
    COUNTIF({pii_hit("credential")}) AS pii_credential_events,
    MIN(IF({hits}, {PII_MASKED_PAGE}, NULL)) AS pii_example_page
  FROM {fact_events}
  WHERE event_date = {date_literal(day)}
)
SELECT
  c.property_id,
  {date_literal(day)} AS event_date,
  (SELECT SUM(events) FROM by_name) AS events,
  c.users,
  c.sessions,
  (SELECT IFNULL(SUM(IF(event_name = 'page_view', events, 0)), 0) FROM by_name) AS page_views,
  c.sessions_with_start,
  c.sessions_with_page_view,
  c.pii_email_events,
  c.pii_contact_param_events,
  c.pii_credential_events,
  c.pii_example_page,
  ARRAY(SELECT AS STRUCT event_name, events FROM by_name ORDER BY event_name) AS event_counts
FROM distinct_counts AS c
WHERE c.property_id IS NOT NULL"""
