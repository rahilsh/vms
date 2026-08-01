-- Target replicated table. Same business shape as source `orders`; the JDBC
-- sink upserts on the primary key and issues DELETEs on tombstones.
CREATE TABLE order_summary (
    order_id         varchar(50)  NOT NULL PRIMARY KEY,
    user_id          varchar(50)  NOT NULL,
    vendor_id        varchar(50)  NOT NULL,
    order_created_at timestamp,
    status           varchar(50),
    updated_at       timestamp
);
