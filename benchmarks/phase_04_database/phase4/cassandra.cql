-- Exploratory read/write model only. No automatic deployment or scoring.
-- Single isolated test node, datacenter1, RF=1. Change DC name before use.
CREATE KEYSPACE IF NOT EXISTS a2_phase4_exploratory
WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}
AND durable_writes = true;

-- scope = immutable experiment id + layer + generation.
-- province_key = 'N' for NULL, otherwise 'V' + unmodified province.
-- Time indexes use signed UTC epoch microseconds. No timestamp rounding.
CREATE TABLE IF NOT EXISTS a2_phase4_exploratory.events_by_place_day (
    scope text, province_key text, utc_day date,
    anchor_us bigint, event_id text, anchor_key text,
    anchor_profile text, article_count int, summary_json text,
    PRIMARY KEY ((scope, province_key, utc_day), anchor_us, event_id)
) WITH CLUSTERING ORDER BY (anchor_us ASC, event_id ASC);

CREATE TABLE IF NOT EXISTS a2_phase4_exploratory.events_by_day (
    scope text, utc_day date, anchor_us bigint, event_id text,
    province_key text, article_count int, summary_json text,
    PRIMARY KEY ((scope, utc_day), anchor_us, event_id)
) WITH CLUSTERING ORDER BY (anchor_us ASC, event_id ASC);

CREATE TABLE IF NOT EXISTS a2_phase4_exploratory.event_by_id (
    scope text, event_id text, anchor_key text, province_key text,
    anchor_us bigint, article_count int, summary_json text,
    PRIMARY KEY ((scope, event_id))
);

-- Bounded by reports of one incident. The application performs the final
-- article_key sort after reading the requested publication range.
CREATE TABLE IF NOT EXISTS a2_phase4_exploratory.members_by_event (
    scope text, event_id text, published_us bigint, article_key text,
    decision_json text, article_json text,
    PRIMARY KEY ((scope, event_id), published_us, article_key)
) WITH CLUSTERING ORDER BY (published_us ASC, article_key ASC);

-- The current version is the per-key point of coordination. A conditional
-- mutation here does not atomically change the lookup tables above.
CREATE TABLE IF NOT EXISTS a2_phase4_exploratory.article_by_key (
    scope text, article_key text, input_fingerprint text,
    published_us bigint, event_id text, review_json text, article_json text,
    field_timestamps_json text, operation_id text,
    PRIMARY KEY ((scope, article_key))
);

CREATE TABLE IF NOT EXISTS a2_phase4_exploratory.revisions_by_article (
    scope text, article_key text, revision_no bigint,
    previous_fingerprint text, replacement_fingerprint text, prior_payload text,
    PRIMARY KEY ((scope, article_key), revision_no)
) WITH CLUSTERING ORDER BY (revision_no DESC);

CREATE TABLE IF NOT EXISTS a2_phase4_exploratory.reviews_by_day (
    scope text, utc_day date, published_us bigint,
    review_id text, article_key text, decision_json text,
    PRIMARY KEY ((scope, utc_day), published_us, review_id)
) WITH CLUSTERING ORDER BY (published_us ASC, review_id ASC);

-- One prepared query per intersected UTC day, inclusive endpoints.
-- SELECT anchor_us, event_id, anchor_key, anchor_profile
-- FROM a2_phase4_exploratory.events_by_place_day
-- WHERE scope=? AND province_key=? AND utc_day=? AND anchor_us>=? AND anchor_us<=?;
-- SELECT article_key, article_json
-- FROM a2_phase4_exploratory.members_by_event
-- WHERE scope=? AND event_id=? AND published_us>=? AND published_us<=?;
