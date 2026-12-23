-- The returns partner's own system. It shares this container to save memory.
CREATE SCHEMA partner;
CREATE TABLE partner.returns (
    event_id      bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    return_id     bigint      NOT NULL,
    order_item_id bigint      NOT NULL,
    quantity      integer     NOT NULL,
    reason        text        NOT NULL,
    returned_at   timestamptz NOT NULL
);
