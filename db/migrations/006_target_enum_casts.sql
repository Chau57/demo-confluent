-- Target database only.
-- The Confluent managed PostgreSQL sink binds Avro strings as varchar, which Postgres will not
-- implicitly convert to an enum column (SQLState 42804). Allow the assignment cast so replicated
-- enum columns (sales_orders.status) are accepted. Does not change any table or column.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_cast
        WHERE castsource = 'varchar'::regtype AND casttarget = 'order_status_enum'::regtype
    ) THEN
        CREATE CAST (varchar AS order_status_enum) WITH INOUT AS ASSIGNMENT;
    END IF;
END
$$;
