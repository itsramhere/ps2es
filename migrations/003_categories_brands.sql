-- The names and descriptions behind products.category and products.brand, which
-- become foreign keys. Both tables have the same shape, so that the programs can
-- treat them alike.
--
-- setup-cdc.sh applies this file on every "make up", so that databases created
-- before it existed get it too. It must stay safe to repeat. The block is one
-- transaction: all of it has happened, or nothing.
DO $$
BEGIN
    IF to_regclass('public.categories') IS NOT NULL THEN
        RETURN;
    END IF;

    -- Nobody may write a new category or brand between the reads below and the
    -- foreign keys. Reads of products go on. While this waits for an open
    -- transaction, all other writers wait behind it, so it soon gives up.
    SET LOCAL lock_timeout = '5s';
    LOCK TABLE products IN SHARE ROW EXCLUSIVE MODE;

    CREATE TABLE categories (
        code        text        PRIMARY KEY,
        name        text        NOT NULL,
        description text        NOT NULL DEFAULT '',
        updated_at  timestamptz NOT NULL DEFAULT now()
    );
    CREATE TABLE brands (LIKE categories INCLUDING ALL);

    -- All that is known about a value in use is the value itself.
    INSERT INTO categories (code, name) SELECT DISTINCT category, category FROM products;
    INSERT INTO brands (code, name) SELECT DISTINCT brand, brand FROM products;

    ALTER TABLE products
        ADD CONSTRAINT products_category_fkey FOREIGN KEY (category) REFERENCES categories,
        ADD CONSTRAINT products_brand_fkey FOREIGN KEY (brand) REFERENCES brands;

    -- fanout reads the products of one category or brand in the order of their ids.
    CREATE INDEX products_category_id_idx ON products (category, id);
    CREATE INDEX products_brand_id_idx ON products (brand, id);

    -- The key of a change is enough for fanout, so the replica identity stays the
    -- primary key.
    ALTER PUBLICATION products_pub ADD TABLE categories, brands;
END
$$;
