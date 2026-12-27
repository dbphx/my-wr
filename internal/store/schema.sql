CREATE TABLE IF NOT EXISTS events (
    id           text PRIMARY KEY,
    mode         text NOT NULL CHECK (mode IN ('inventory', 'session')),
    state        text NOT NULL DEFAULT 'scheduled'
                 CHECK (state IN ('scheduled', 'queueing', 'open', 'paused', 'closed')),
    capacity     int NOT NULL CHECK (capacity >= 0),
    rate         int NOT NULL CHECK (rate > 0),
    hold_seconds int NOT NULL CHECK (hold_seconds > 0),
    serving      bigint NOT NULL DEFAULT 0,
    issued       bigint NOT NULL DEFAULT 0,
    ceiling      bigint NOT NULL DEFAULT 0,
    epoch        bigint NOT NULL DEFAULT 0,
    created_at   timestamptz NOT NULL DEFAULT now(),
    closed_at    timestamptz,
    CHECK (serving <= issued AND issued <= ceiling)
);

-- Numbers in (from_no, to_no] may never have been handed out.
CREATE TABLE IF NOT EXISTS event_gaps (
    event_id text NOT NULL REFERENCES events (id),
    from_no  bigint NOT NULL,
    to_no    bigint NOT NULL,
    PRIMARY KEY (event_id, from_no),
    CHECK (from_no < to_no)
);

-- One row per slot. The row count is the capacity, so it cannot be exceeded.
CREATE TABLE IF NOT EXISTS slots (
    id         bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id   text NOT NULL REFERENCES events (id),
    state      text NOT NULL DEFAULT 'free' CHECK (state IN ('free', 'held', 'confirmed')),
    user_id    text,
    claim_id   uuid,
    expires_at timestamptz,
    CHECK ((state = 'free') = (user_id IS NULL)),
    CHECK ((state = 'free') = (claim_id IS NULL)),
    CHECK ((state = 'held') = (expires_at IS NOT NULL))
) WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.02);

CREATE UNIQUE INDEX IF NOT EXISTS slots_one_per_user ON slots (event_id, user_id) WHERE state <> 'free';
CREATE INDEX IF NOT EXISTS slots_free ON slots (event_id) WHERE state = 'free';
CREATE INDEX IF NOT EXISTS slots_expiry ON slots (event_id, expires_at) WHERE state = 'held';

-- A ticket number can be exchanged once.
-- No foreign key to events: checking it would make every claim lock the same row.
CREATE TABLE IF NOT EXISTS claims (
    event_id   text NOT NULL,
    ticket_no  bigint NOT NULL,
    id         uuid NOT NULL UNIQUE,
    user_id    text NOT NULL,
    slot_id    bigint NOT NULL,
    released   boolean NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, ticket_no)
);
CREATE INDEX IF NOT EXISTS claims_recent ON claims (event_id, created_at);

-- With a fixed turn the clock starts when a number is called, not at the claim.
ALTER TABLE events ADD COLUMN IF NOT EXISTS fixed_turn boolean NOT NULL DEFAULT false;

-- When numbers were called: everything above the previous row, up to to_no.
CREATE TABLE IF NOT EXISTS calls (
    event_id text NOT NULL,
    to_no    bigint NOT NULL,
    at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, to_no)
);

-- Limits shared by all events; 0 means no limit. Always exactly one row, which
-- is also the lock for every change that needs room.
CREATE TABLE IF NOT EXISTS system_limits (
    one        boolean PRIMARY KEY DEFAULT true CHECK (one),
    max_inside int NOT NULL DEFAULT 0 CHECK (max_inside >= 0),
    max_rate   int NOT NULL DEFAULT 0 CHECK (max_rate >= 0)
);
INSERT INTO system_limits DEFAULT VALUES ON CONFLICT DO NOTHING;

-- With a draw, numbers up to draw_to are put in random order when the event
-- opens. draw_seed is empty until then and never changes afterwards.
ALTER TABLE events ADD COLUMN IF NOT EXISTS draw boolean NOT NULL DEFAULT false;
ALTER TABLE events ADD COLUMN IF NOT EXISTS draw_seed text NOT NULL DEFAULT '';
ALTER TABLE events ADD COLUMN IF NOT EXISTS draw_to bigint NOT NULL DEFAULT 0;
