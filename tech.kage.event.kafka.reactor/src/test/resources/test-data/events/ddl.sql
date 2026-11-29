CREATE SCHEMA IF NOT EXISTS events;

CREATE TABLE IF NOT EXISTS events.topic_offsets (
    topic text,
    "partition" integer,
    "offset" bigint,

    PRIMARY KEY (topic, "partition")
);

CREATE TABLE IF NOT EXISTS events.test_projection (
    topic text,
    "partition" integer,
    "offset" bigint
);

TRUNCATE TABLE events.topic_offsets;
TRUNCATE TABLE events.test_projection;

DROP TRIGGER IF EXISTS lower_unchanged_offset ON events.topic_offsets;
