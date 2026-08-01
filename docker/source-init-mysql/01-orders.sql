-- ---------------------------------------------------------------------------
-- Source schema, CDC user, seed rows, and a fast row generator for load tests.
-- ---------------------------------------------------------------------------

CREATE TABLE ordersdb.orders (
    order_id         varchar(50)  NOT NULL PRIMARY KEY,
    user_id          varchar(50)  NOT NULL,
    vendor_id        varchar(50)  NOT NULL,
    order_created_at datetime     NOT NULL,
    status           varchar(50)  NOT NULL,
    updated_at       datetime     NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
);

-- Debezium CDC user (row-based binlog reader).
CREATE USER 'debezium'@'%' IDENTIFIED BY 'dbz';
GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT, LOCK TABLES
    ON *.* TO 'debezium'@'%';
FLUSH PRIVILEGES;

-- Seed rows so the functional e2e can verify the initial snapshot.
INSERT INTO ordersdb.orders (order_id, user_id, vendor_id, order_created_at, status) VALUES
    ('ORD-1', 'USR-1', 'VENDOR-A', '2026-01-01 10:00:00', 'CREATED'),
    ('ORD-2', 'USR-2', 'VENDOR-A', '2026-01-01 11:00:00', 'CREATED'),
    ('ORD-3', 'USR-3', 'VENDOR-B', '2026-01-01 12:00:00', 'CREATED');

-- gen_orders(total, batch): inserts `total` synthetic orders in `batch`-sized
-- multi-row INSERTs (each a separate transaction -> many binlog events, so the
-- load streams through CDC like real traffic rather than one giant commit).
-- IDs are ORD-<n> for n in [seed_max+1 .. seed_max+total] to avoid PK clashes.
DELIMITER //
CREATE PROCEDURE ordersdb.gen_orders(IN total BIGINT, IN batch INT)
BEGIN
    DECLARE base BIGINT DEFAULT 0;
    DECLARE done BIGINT DEFAULT 0;
    SET SESSION cte_max_recursion_depth = 100000000;
    SELECT COALESCE(MAX(CAST(SUBSTRING(order_id, 5) AS UNSIGNED)), 0) INTO base
        FROM ordersdb.orders WHERE order_id LIKE 'ORD-%';
    WHILE done < total DO
        INSERT INTO ordersdb.orders (order_id, user_id, vendor_id, order_created_at, status)
        WITH RECURSIVE seq(n) AS (
            SELECT done + 1
            UNION ALL
            SELECT n + 1 FROM seq WHERE n < done + batch AND n < total
        )
        SELECT CONCAT('ORD-', base + n),
               CONCAT('USR-', n MOD 100000),
               CONCAT('VENDOR-', n MOD 20),
               NOW(),
               'CREATED'
        FROM seq;
        SET done = done + batch;
    END WHILE;
END //
DELIMITER ;
