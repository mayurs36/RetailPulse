CREATE OR REFRESH MATERIALIZED VIEW retail_data_quality
AS

SELECT
    COUNT(*) AS total_records,

    SUM(CASE
        WHEN order_id IS NULL THEN 1 ELSE 0
    END) AS null_order_ids,

    SUM(CASE
        WHEN quantity <= 0 THEN 1 ELSE 0
    END) AS invalid_quantities,

    SUM(CASE
        WHEN unit_price <= 0 THEN 1 ELSE 0
    END) AS invalid_prices,

    SUM(CASE
        WHEN product_name IS NULL
          OR TRIM(product_name) = ''
        THEN 1 ELSE 0
    END) AS missing_product_names,

    SUM(CASE
        WHEN payment_method IS NOT NULL
         AND payment_method NOT IN (
            'UPI',
            'Credit Card',
            'Debit Card',
            'Cash'
         )
        THEN 1 ELSE 0
    END) AS invalid_payment_methods

FROM workspace.default.retail_bronze;