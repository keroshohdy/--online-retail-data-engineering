-- q1_monthly_revenue
SELECT d.year,
       d.month,
       ROUND(SUM(CASE WHEN f.is_cancellation = 0 THEN f.total_amount_gbp ELSE 0 END), 2) AS revenue_gbp,
       ROUND(SUM(CASE WHEN f.is_cancellation = 0 THEN f.total_amount_eur ELSE 0 END), 2) AS revenue_eur,
       ROUND(SUM(CASE WHEN f.is_cancellation = 0 THEN f.total_amount_usd ELSE 0 END), 2) AS revenue_usd,
       ROUND(SUM(f.total_amount_gbp), 2) AS net_revenue_gbp,
       COUNT(DISTINCT CASE WHEN f.is_cancellation = 0 THEN f.invoice_no END) AS completed_invoices,
       COUNT(DISTINCT f.invoice_no) AS total_invoices
FROM fact_sales f
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.year, d.month
ORDER BY d.year, d.month;

-- q2_top_products
SELECT p.stock_code,
       p.description,
       ROUND(SUM(CASE WHEN f.is_cancellation = 0 THEN f.total_amount_gbp ELSE 0 END), 2) AS revenue_gbp,
       ROUND(SUM(CASE WHEN f.is_cancellation = 0 THEN f.total_amount_eur ELSE 0 END), 2) AS revenue_eur,
       ROUND(SUM(CASE WHEN f.is_cancellation = 0 THEN f.total_amount_usd ELSE 0 END), 2) AS revenue_usd,
       SUM(CASE WHEN f.is_cancellation = 0 THEN f.quantity ELSE 0 END) AS units_sold
FROM fact_sales f
JOIN dim_product p ON f.product_key = p.product_key
WHERE UPPER(TRIM(p.stock_code)) NOT IN (
    'MANUAL', 'POST', 'DOT', 'M', 'D', 'C2', 'PADS',
    'BANK CHARGES', 'AMAZONFEE', 'ADJUST', 'ADJUST2', 'CRUK', 'S'
)
GROUP BY p.stock_code, p.description
ORDER BY revenue_gbp DESC
LIMIT 10;

-- q3_top_countries
SELECT c.country_name,
       ROUND(SUM(CASE WHEN f.is_cancellation = 0 THEN f.total_amount_gbp ELSE 0 END), 2) AS revenue_gbp,
       ROUND(SUM(CASE WHEN f.is_cancellation = 0 THEN f.total_amount_eur ELSE 0 END), 2) AS revenue_eur,
       ROUND(SUM(CASE WHEN f.is_cancellation = 0 THEN f.total_amount_usd ELSE 0 END), 2) AS revenue_usd,
       COUNT(DISTINCT CASE WHEN f.is_cancellation = 0 THEN f.invoice_no END) AS completed_invoices,
       COUNT(DISTINCT f.invoice_no) AS total_invoices,
       COUNT(DISTINCT f.customer_key) AS customers
FROM fact_sales f
JOIN dim_country c ON f.country_key = c.country_key
GROUP BY c.country_name
ORDER BY revenue_gbp DESC
LIMIT 15;

-- q4_cancellation_rate
SELECT COUNT(DISTINCT CASE WHEN is_cancellation = 1 THEN invoice_no END) AS cancelled_invoices,
       COUNT(DISTINCT CASE WHEN is_cancellation = 0 THEN invoice_no END) AS normal_invoices,
       COUNT(DISTINCT invoice_no) AS total_invoices,
       ROUND(
           100.0 * COUNT(DISTINCT CASE WHEN is_cancellation = 1 THEN invoice_no END)
           / NULLIF(COUNT(DISTINCT invoice_no), 0),
           2
       ) AS cancellation_rate_pct
FROM fact_sales;

-- q5_cancellation_trend
SELECT d.year,
       d.month,
       COUNT(DISTINCT CASE WHEN f.is_cancellation = 1 THEN f.invoice_no END) AS cancelled_invoices,
       COUNT(DISTINCT f.invoice_no) AS total_invoices,
       ROUND(
           100.0 * COUNT(DISTINCT CASE WHEN f.is_cancellation = 1 THEN f.invoice_no END)
           / NULLIF(COUNT(DISTINCT f.invoice_no), 0),
           2
       ) AS cancellation_rate_pct
FROM fact_sales f
JOIN dim_date d ON f.date_key = d.date_key
GROUP BY d.year, d.month
ORDER BY d.year, d.month;