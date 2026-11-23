CREATE TABLE orders
(
    id               UUID PRIMARY KEY,
    status           VARCHAR(255) NOT NULL,
    shipping_address VARCHAR(255)
);
