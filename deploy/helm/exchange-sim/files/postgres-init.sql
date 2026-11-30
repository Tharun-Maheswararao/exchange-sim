-- One lease row per shard. Expiry is judged with the database clock (now()).
CREATE TABLE engine_lease (
    shard      integer     PRIMARY KEY,
    holder     text        NOT NULL,
    expires_at timestamptz NOT NULL
);

-- Exactly-once sinks: each consumer stores its next offset per partition in the same
-- transaction as the rows it writes.
CREATE TABLE sink_offsets (
    consumer        text    NOT NULL,
    topic_partition integer NOT NULL,
    next_offset     bigint  NOT NULL,
    PRIMARY KEY (consumer, topic_partition)
);

-- Risk service: positions and open orders per account (account = session).
CREATE TABLE positions (
    account bigint NOT NULL,
    symbol  text   NOT NULL,
    qty     bigint NOT NULL,
    PRIMARY KEY (account, symbol)
);

CREATE TABLE open_orders (
    order_id bigint PRIMARY KEY,
    account  bigint  NOT NULL,
    symbol   text    NOT NULL,
    side     char(1) NOT NULL,
    price    bigint  NOT NULL,
    leaves   bigint  NOT NULL
);
CREATE INDEX open_orders_account ON open_orders (account);

-- Market data and query service: every fill exactly once.
CREATE TABLE fills (
    fill_id    text    PRIMARY KEY,  -- shard/srcOffset/matchSeq/A|P
    shard      integer NOT NULL,
    src_offset bigint  NOT NULL,
    match_seq  integer NOT NULL,
    aggressor  boolean NOT NULL,
    session    bigint  NOT NULL,
    order_id   bigint  NOT NULL,
    symbol     text    NOT NULL,
    side       char(1) NOT NULL,
    price      bigint  NOT NULL,
    qty        bigint  NOT NULL
);
CREATE INDEX fills_session ON fills (session);

-- Market data service: periodic book snapshots for restart.
CREATE TABLE md_snapshots (
    id       integer PRIMARY KEY,
    offsets  text        NOT NULL,
    books    bytea       NOT NULL,
    taken_at timestamptz NOT NULL
);

-- Gateways: each account is owned by one gateway at a time (plan 8.2).
CREATE TABLE account_owner (
    account    bigint      PRIMARY KEY,
    gateway    text        NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX account_owner_gateway ON account_owner (gateway);
