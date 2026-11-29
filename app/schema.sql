CREATE TABLE IF NOT EXISTS feature_defs (
    name        text PRIMARY KEY,
    ttl_seconds integer NOT NULL CHECK (ttl_seconds > 0)
);

-- One row per (entity, feature, event time). event_ts is when the value became
-- true in the world; created_ts is when we learned about it.
CREATE TABLE IF NOT EXISTS feature_values (
    entity_id  text             NOT NULL,
    feature    text             NOT NULL REFERENCES feature_defs(name),
    value      double precision NOT NULL,
    event_ts   timestamptz      NOT NULL,
    created_ts timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (entity_id, feature, event_ts)
);

CREATE INDEX IF NOT EXISTS feature_values_lookup
    ON feature_values (feature, entity_id, event_ts DESC);
