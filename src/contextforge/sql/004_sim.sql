-- Simulator checkpoint (a single row). Updated in the same transaction as the shop writes
-- it describes, so a crashed replay resumes exactly where it left off.
CREATE TABLE IF NOT EXISTS sim.replay_state (
    id             SMALLINT PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    virtual_clock  TIMESTAMPTZ NOT NULL,
    time_offset    INTERVAL NOT NULL DEFAULT '0',
    events_applied BIGINT NOT NULL DEFAULT 0,
    started_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
