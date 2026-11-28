CREATE TABLE sink (
    event_id uuid PRIMARY KEY,
    user_id text NOT NULL,
    seq bigint NOT NULL,
    pod text NOT NULL,
    topic text NOT NULL,
    partition integer NOT NULL,
    offset_value bigint NOT NULL,
    arrival_id bigserial UNIQUE NOT NULL
);
CREATE TABLE stats (id boolean PRIMARY KEY DEFAULT true CHECK (id), duplicates bigint NOT NULL DEFAULT 0);
INSERT INTO stats DEFAULT VALUES;
CREATE TABLE producer_progress (pod text PRIMARY KEY, sent integer NOT NULL);
