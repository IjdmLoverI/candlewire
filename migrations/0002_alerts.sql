-- Price alerts and the outbox. No accounts: `client` is a random id the browser keeps in its own storage.
CREATE TABLE alerts (
    id         text    PRIMARY KEY,
    client     text    NOT NULL,
    -- a keyed hash of the address that made it, to limit alerts per address; not the address
    owner      text    NOT NULL DEFAULT '',
    exchange   text    NOT NULL,
    symbol     text    NOT NULL,
    direction  text    NOT NULL,
    price      numeric NOT NULL,
    target     jsonb   NOT NULL,
    created_ms bigint  NOT NULL,
    fired_ms   bigint
);
CREATE INDEX alerts_client ON alerts (client, created_ms DESC);

CREATE TABLE outbox (
    id         bigserial PRIMARY KEY,
    client     text   NOT NULL,
    alert_id   text   NOT NULL,
    text       text   NOT NULL,
    -- the same facts as fields, so the page can write the message in its own language
    data       jsonb  NOT NULL DEFAULT '{}'::jsonb,
    created_ms bigint NOT NULL
);
CREATE INDEX outbox_client ON outbox (client, id DESC);
