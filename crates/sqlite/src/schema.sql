CREATE TABLE IF NOT EXISTS bindings (
    id TEXT PRIMARY KEY, connection TEXT NOT NULL, body TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS by_connection ON bindings(connection);

-- Denials retain only the event key and reason. Revocation is monotone.
CREATE TABLE IF NOT EXISTS inbox (
    seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE,
    connection TEXT NOT NULL, event_id TEXT NOT NULL, event TEXT,
    binding TEXT, target TEXT, can_reply INTEGER NOT NULL DEFAULT 0,
    revoked INTEGER NOT NULL DEFAULT 0, denial TEXT, receipt TEXT,
    state TEXT NOT NULL CHECK (state IN ('denied','ready','leased','done','failed')),
    token TEXT, due INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
    UNIQUE(connection,event_id)
);
CREATE INDEX IF NOT EXISTS by_target ON inbox(target,seq)
    WHERE state IN ('ready','leased') AND revoked=0;
CREATE INDEX IF NOT EXISTS by_due ON inbox(due,seq)
    WHERE state IN ('ready','leased') AND revoked=0;

CREATE TABLE IF NOT EXISTS outbox (
    seq INTEGER PRIMARY KEY, id TEXT NOT NULL UNIQUE,
    delivery TEXT NOT NULL REFERENCES inbox(id), report TEXT NOT NULL,
    body TEXT NOT NULL, receipt TEXT,
    state TEXT NOT NULL CHECK (state IN ('ready','sending','sent','unknown','failed')),
    token TEXT, due INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
    UNIQUE(delivery,report)
);
CREATE INDEX IF NOT EXISTS outbound_due ON outbox(state,due);
