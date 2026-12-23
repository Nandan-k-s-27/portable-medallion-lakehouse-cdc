CREATE SCHEMA cdc;

CREATE TABLE cdc.change_log (
    change_id  bigint      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tx_id      xid8        NOT NULL DEFAULT pg_current_xact_id(),
    table_name text        NOT NULL,
    op         char(1)     NOT NULL CHECK (op IN ('I', 'U', 'D')),
    row_data   jsonb       NOT NULL,
    changed_at timestamptz NOT NULL
);
CREATE INDEX change_log_tx ON cdc.change_log (tx_id, change_id);

-- clock_timestamp(), not now(): now() is the transaction start, so two changes to one row in one
-- transaction would share a timestamp and the SCD2 dimension could not order them.
--
-- shop.sim_now lets the simulator replay months of history in minutes. It moves the clock's
-- starting point; time still advances inside the transaction. Unset, this is the real clock.
CREATE FUNCTION cdc.clock() RETURNS timestamptz LANGUAGE sql VOLATILE AS $$
    SELECT COALESCE(
        NULLIF(current_setting('shop.sim_now', true), '')::timestamptz + (clock_timestamp() - now()),
        clock_timestamp()
    )
$$;

CREATE FUNCTION cdc.capture() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        INSERT INTO cdc.change_log (table_name, op, row_data, changed_at)
        VALUES (TG_TABLE_NAME, 'D', to_jsonb(OLD), cdc.clock());
    ELSE
        INSERT INTO cdc.change_log (table_name, op, row_data, changed_at)
        VALUES (TG_TABLE_NAME, left(TG_OP, 1), to_jsonb(NEW), cdc.clock());
    END IF;
    RETURN NULL;
END $$;

CREATE TRIGGER customers_cdc AFTER INSERT OR UPDATE OR DELETE ON shop.customers
FOR EACH ROW EXECUTE FUNCTION cdc.capture();
CREATE TRIGGER products_cdc AFTER INSERT OR UPDATE OR DELETE ON shop.products
FOR EACH ROW EXECUTE FUNCTION cdc.capture();
CREATE TRIGGER orders_cdc AFTER INSERT OR UPDATE OR DELETE ON shop.orders
FOR EACH ROW EXECUTE FUNCTION cdc.capture();
CREATE TRIGGER order_items_cdc AFTER INSERT OR UPDATE OR DELETE ON shop.order_items
FOR EACH ROW EXECUTE FUNCTION cdc.capture();
