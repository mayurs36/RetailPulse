CREATE OR REFRESH MATERIALIZED VIEW retail_quarantine
COMMENT 'Invalid retail records retained for investigation'
AS

SELECT
    *,
    CONCAT_WS(', ',
        CASE WHEN order_id IS NULL
             THEN 'NULL_ORDER_ID' END,

        CASE WHEN quantity <= 0
             THEN 'INVALID_QUANTITY' END,

        CASE WHEN unit_price <= 0
             THEN 'INVALID_PRICE' END,

        CASE WHEN product_name IS NULL
                  OR TRIM(product_name) = ''
             THEN 'MISSING_PRODUCT_NAME' END,

        CASE WHEN payment_method IS NOT NULL
                  AND payment_method NOT IN
                  ('UPI', 'Credit Card', 'Debit Card', 'Cash')
             THEN 'INVALID_PAYMENT_METHOD' END
    ) AS rejection_reason

FROM workspace.default.retail_bronze

WHERE order_id IS NULL
   OR quantity <= 0
   OR unit_price <= 0
   OR product_name IS NULL
   OR TRIM(product_name) = ''
   OR (
       payment_method IS NOT NULL
       AND payment_method NOT IN
       ('UPI', 'Credit Card', 'Debit Card', 'Cash')
   );