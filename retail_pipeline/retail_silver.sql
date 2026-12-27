CREATE OR REFRESH MATERIALIZED VIEW retail_silver
COMMENT 'Cleaned retail sales data with payment information'
AS

WITH cleaned_data AS (
    SELECT
        order_id,
        order_date,
        customer_id,
        product_id,
        TRIM(product_name) AS product_name,
        quantity,
        unit_price,
        TRIM(store_city) AS store_city,
        payment_method,

        ROW_NUMBER() OVER (
            PARTITION BY order_id
            ORDER BY order_date DESC
        ) AS row_num

    FROM workspace.default.retail_bronze

    WHERE order_id IS NOT NULL
      AND order_date IS NOT NULL
      AND quantity > 0
      AND unit_price > 0
      AND product_name IS NOT NULL
      AND TRIM(product_name) <> ''
      AND store_city IS NOT NULL
      AND _rescued_data IS NULL
      AND (
          payment_method IS NULL
          OR payment_method IN (
              'UPI',
              'Credit Card',
              'Debit Card',
              'Cash'
          )
      )
)

SELECT
    order_id,
    order_date,
    customer_id,
    product_id,
    product_name,
    quantity,
    unit_price,
    store_city,
    payment_method,
    ROUND(quantity * unit_price, 2) AS total_amount

FROM cleaned_data
WHERE row_num = 1;