-- One lease row per shard. Expiry is judged with the database clock (now()).
CREATE TABLE engine_lease (
    shard      integer     PRIMARY KEY,
    holder     text        NOT NULL,
    expires_at timestamptz NOT NULL
);
