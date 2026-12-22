CREATE TABLE candles (
    exchange    text    NOT NULL,
    symbol      text    NOT NULL,
    interval    text    NOT NULL,
    open_ms     bigint  NOT NULL,
    open        numeric NOT NULL,
    high        numeric NOT NULL,
    low         numeric NOT NULL,
    close       numeric NOT NULL,
    volume      numeric NOT NULL,
    trades      integer NOT NULL,
    first_ts_ms bigint  NOT NULL,
    last_ts_ms  bigint  NOT NULL,
    closed      boolean NOT NULL,
    -- a trade for this candle arrived after it was closed and is missing from it
    incomplete  boolean NOT NULL DEFAULT false,
    PRIMARY KEY (exchange, symbol, interval, open_ms)
);

CREATE TABLE gaps (
    exchange text   NOT NULL,
    symbol   text   NOT NULL,
    from_ms  bigint NOT NULL,
    to_ms    bigint NOT NULL,
    reason   text   NOT NULL,
    PRIMARY KEY (exchange, symbol, from_ms)
);

-- What a restart needs: open candles, recent trade ids and the builder clock, saved in the same
-- transaction as the candles they belong to.
CREATE TABLE builder_state (
    exchange text   NOT NULL,
    symbol   text   NOT NULL,
    snapshot jsonb  NOT NULL,
    saved_ms bigint NOT NULL,
    PRIMARY KEY (exchange, symbol)
);

-- When each feed was last known to be alive, so a restart can tell how long the data stopped.
CREATE TABLE feed_state (
    exchange text   PRIMARY KEY,
    alive_ms bigint NOT NULL,
    -- true after a clean stop; false while running, so a start after a crash can tell
    clean    boolean NOT NULL DEFAULT false
);

-- Small facts the server keeps for itself, for example the secret that hashes addresses.
CREATE TABLE meta (
    key   text PRIMARY KEY,
    value text NOT NULL
);
