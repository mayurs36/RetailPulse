CREATE OR REFRESH MATERIALIZED VIEW retail_gold
COMMENT 'Retail sales aggregated by city, product and payment method'
AS

SELECT
    store_city,
    product_name,
    payment_method,

    COUNT(DISTINCT order_id) AS total_orders,

    SUM(quantity) AS total_quantity,

    ROUND(SUM(total_amount), 2) AS total_revenue,

    ROUND(AVG(total_amount), 2) AS average_order_value

FROM workspace.default.retail_silver

GROUP BY
    store_city,
    product_name,
    payment_method;