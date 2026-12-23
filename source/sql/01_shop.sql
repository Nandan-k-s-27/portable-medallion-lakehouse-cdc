-- The retailer's system of record. It has few constraints on purpose: like many older shop
-- databases it accepts a negative amount or an unknown currency, and the lakehouse must cope.
CREATE SCHEMA shop;

CREATE TABLE shop.customers (
    customer_id bigint PRIMARY KEY,
    full_name   text,
    email       text,
    phone       text,
    city        text,
    segment     text,
    created_at  timestamptz NOT NULL,
    updated_at  timestamptz NOT NULL
);

CREATE TABLE shop.products (
    product_id  bigint PRIMARY KEY,
    sku         text NOT NULL,
    name        text,
    category    text,
    list_price  numeric(18, 2),        -- INR
    is_active   boolean NOT NULL DEFAULT true,
    updated_at  timestamptz NOT NULL
);

CREATE TABLE shop.orders (
    order_id    bigint PRIMARY KEY,
    customer_id bigint,                -- no foreign key: customers can be erased, their orders stay
    order_ts    timestamptz NOT NULL,
    status      text NOT NULL,
    currency    text,
    amount      numeric(18, 2),
    updated_at  timestamptz NOT NULL
);

CREATE TABLE shop.order_items (
    order_item_id bigint PRIMARY KEY,
    order_id      bigint NOT NULL REFERENCES shop.orders ON DELETE CASCADE,
    product_id    bigint NOT NULL,
    quantity      integer NOT NULL,
    unit_price    numeric(18, 2) NOT NULL,   -- in the order's currency
    unit_cost     numeric(18, 2) NOT NULL,   -- in the order's currency, as it was at sale time
    updated_at    timestamptz NOT NULL
);
CREATE INDEX order_items_order ON shop.order_items (order_id);
CREATE INDEX orders_updated ON shop.orders (order_ts);
