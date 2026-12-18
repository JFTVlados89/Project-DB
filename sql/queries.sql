-- Этапы 2 и 3. Выполнить от владельца объектов после schema.sql, seed.sql и ETL.
-- Семь отчётов в конце читают исходные таблицы и предназначены для DBA.
-- Права чтения представлений для прикладных ролей задаются в roles.sql.
-- Коэффициент 0.01 переводит проценты в доли без целочисленного деления.
-- Одна запись sales_record считается одной продажей. Цена и прочие атрибуты
-- товара берутся из текущей карточки product. Скидка указана в процентах.

BEGIN;

-- Аналитику доступны обобщённая география и диапазон стоимости доставки.
-- В справочнике Singapore записан как город-государство без значения country.
CREATE OR REPLACE VIEW public.v_sales_anonymized
WITH (security_barrier = true) AS
SELECT
    s.product_sk,
    '***'::text AS city,
    COALESCE(l.country, CASE WHEN l.city = 'Singapore' THEN 'Singapore'
                             ELSE 'Unknown' END) AS region,
    a.range_code AS age_range,
    g.gender_name,
    m.method_name AS shipping_method,
    s.seasonality,
    CASE
        WHEN s.shipping_cost < 15 THEN '0-15'
        WHEN s.shipping_cost < 30 THEN '15-30'
        ELSE '30+'
    END AS shipping_cost_range
FROM public.sales_record AS s
JOIN public.location AS l ON l.location_id = s.location_id
JOIN public.age_group AS a ON a.age_group_id = s.age_group_id
JOIN public.gender AS g ON g.gender_id = s.gender_id
JOIN public.shipping_method AS m ON m.shipping_method_id = s.shipping_method_id;

-- Каталог для аналитика. Код поставщика маскируется, остаток показывается диапазоном.
CREATE OR REPLACE VIEW public.v_product_analytics
WITH (security_barrier = true) AS
SELECT
    product_sk,
    product_id,
    product_name,
    category_id,
    LEFT(supplier_id, 1) || '***' AS supplier_masked,
    CASE
        WHEN stock_level < 100 THEN 'LOW'
        WHEN stock_level <= 350 THEN 'MEDIUM'
        ELSE 'HIGH'
    END AS stock_status
FROM public.product;

-- Оператору нужны цена, налог и точное наличие для регистрации продажи.
CREATE OR REPLACE VIEW public.v_product_ops AS
SELECT
    product_sk,
    product_id,
    product_name,
    category_id,
    price,
    tax_rate,
    stock_level
FROM public.product;

-- Одна строка на сочетание семи срезов из раздела 5.2 карты данных.
-- Для inventory_manager в roles.sql требуется ограничить доступ к клиентским срезам.
-- WITH NO DATA позволяет при первом запуске выполнить расчёт только один раз.
CREATE MATERIALIZED VIEW IF NOT EXISTS public.mv_sales_analytics AS
WITH sales AS (
    SELECT
        c.category_name,
        COALESCE(l.country, CASE WHEN l.city = 'Singapore' THEN 'Singapore'
                                 ELSE 'Unknown' END) AS region,
        a.range_code AS age_range,
        g.gender_name,
        m.method_name AS shipping_method,
        s.seasonality,
        CASE
            WHEN item.stock_level < 100 THEN 'LOW'
            WHEN item.stock_level <= 350 THEN 'MEDIUM'
            ELSE 'HIGH'
        END AS stock_status,
        s.product_sk,
        item.price,
        s.discount,
        item.price * s.discount * 0.01 AS discount_amount,
        s.shipping_cost,
        s.popularity_index,
        item.return_rate
    FROM public.sales_record AS s
    JOIN public.product AS item ON item.product_sk = s.product_sk
    JOIN public.category AS c ON c.category_id = item.category_id
    JOIN public.location AS l ON l.location_id = s.location_id
    JOIN public.age_group AS a ON a.age_group_id = s.age_group_id
    JOIN public.gender AS g ON g.gender_id = s.gender_id
    JOIN public.shipping_method AS m ON m.shipping_method_id = s.shipping_method_id
)
SELECT
    category_name,
    region,
    age_range,
    gender_name,
    shipping_method,
    seasonality,
    stock_status,
    COUNT(*) AS total_orders,
    COUNT(DISTINCT product_sk) AS unique_products,
    SUM(price) AS gross_revenue,
    SUM(price - discount_amount) AS net_revenue,
    SUM(discount_amount) AS total_discount_amount,
    ROUND(AVG(discount), 4) AS avg_discount,
    ROUND(AVG(price - discount_amount), 4) AS avg_order_value,
    SUM(shipping_cost) AS total_shipping_cost,
    ROUND(AVG(shipping_cost), 4) AS avg_shipping_cost,
    ROUND(AVG(popularity_index), 4) AS avg_popularity_index,
    ROUND(AVG(return_rate), 4) AS avg_return_rate
FROM sales
GROUP BY category_name, region, age_range, gender_name,
         shipping_method, seasonality, stock_status
WITH NO DATA;

-- После новых загрузок достаточно повторить следующую команду.
REFRESH MATERIALIZED VIEW public.mv_sales_analytics;

COMMIT;

-- 1. Закупки. Найти 15 поставщиков с максимальной выручкой после скидок
-- среди тех, у кого риск возврата выше среднего для их набора категорий.
-- Вес каждой категории равен числу продаж поставщика в ней.
WITH supplier_categories AS (
    SELECT
        p.supplier_id,
        p.category_id,
        COUNT(*) AS sales_count,
        SUM(p.price * (1 - s.discount * 0.01)) AS revenue,
        SUM(p.return_rate) AS return_rate_sum
    FROM public.product AS p
    JOIN public.sales_record AS s ON s.product_sk = p.product_sk
    GROUP BY p.supplier_id, p.category_id
),
category_rates AS (
    SELECT
        category_id,
        SUM(return_rate_sum) / SUM(sales_count) AS category_rate
    FROM supplier_categories
    GROUP BY category_id
)
SELECT
    sc.supplier_id,
    SUM(sc.revenue) AS net_revenue,
    ROUND(SUM(sc.return_rate_sum) / SUM(sc.sales_count), 2) AS avg_return_rate,
    ROUND(SUM(cr.category_rate * sc.sales_count) / SUM(sc.sales_count), 2) AS benchmark_rate
FROM supplier_categories AS sc
JOIN category_rates AS cr ON cr.category_id = sc.category_id
GROUP BY sc.supplier_id
HAVING SUM(sc.return_rate_sum) > SUM(cr.category_rate * sc.sales_count)
ORDER BY net_revenue DESC, sc.supplier_id
LIMIT 15;

-- 2. Склад. Дефицит у лидеров спроса либо избыток товара без продаж.
-- Дефицит: одновременно в верхних 10% по продажам и средней популярности.
-- Равные результаты имеют одинаковый ранг. Неликвиды проверяются отдельно.
WITH demand AS (
    SELECT
        p.product_sk,
        p.category_id,
        COUNT(s.sale_id) AS sales_count,
        AVG(s.popularity_index) AS avg_popularity
    FROM public.product AS p
    LEFT JOIN public.sales_record AS s ON s.product_sk = p.product_sk
    GROUP BY p.product_sk
),
ranked AS (
    SELECT
        d.*,
        PERCENT_RANK() OVER (
            PARTITION BY category_id ORDER BY sales_count DESC
        ) AS sales_rank,
        PERCENT_RANK() OVER (
            PARTITION BY category_id ORDER BY avg_popularity DESC NULLS LAST
        ) AS popularity_rank
    FROM demand AS d
)
SELECT
    c.category_name,
    p.product_id,
    p.product_name,
    r.sales_count,
    ROUND(r.avg_popularity, 2) AS avg_popularity_index,
    p.stock_level,
    CASE WHEN r.sales_count = 0 THEN 'NO_SALES' ELSE 'SHORTAGE' END AS issue
FROM ranked AS r
JOIN public.product AS p ON p.product_sk = r.product_sk
JOIN public.category AS c ON c.category_id = r.category_id
WHERE (r.sales_count > 0 AND r.sales_rank <= 0.1
       AND r.popularity_rank <= 0.1 AND p.stock_level < 50)
   OR (r.sales_count = 0 AND p.stock_level > 400)
ORDER BY c.category_name, issue, r.sales_count DESC, p.product_id;

-- 3. Ассортимент. Сравнить позиции товара в двух рейтингах, его вклад
-- в выручку после скидок и отклонение цены от средней по товарам категории.
WITH totals AS (
    SELECT
        p.category_id,
        p.product_id,
        p.product_name,
        p.price,
        p.price * COUNT(s.sale_id) AS gross_revenue,
        COALESCE(SUM(p.price * (1 - s.discount * 0.01)), 0) AS net_revenue
    FROM public.product AS p
    LEFT JOIN public.sales_record AS s ON s.product_sk = p.product_sk
    GROUP BY p.product_sk
),
ranked AS (
    SELECT
        t.*,
        DENSE_RANK() OVER (category_window ORDER BY gross_revenue DESC) AS gross_rank,
        DENSE_RANK() OVER (category_window ORDER BY net_revenue DESC) AS net_rank,
        SUM(net_revenue) OVER category_window AS category_revenue,
        AVG(price) OVER category_window AS avg_price
    FROM totals AS t
    WINDOW category_window AS (PARTITION BY category_id)
)
SELECT
    c.category_name,
    r.product_id,
    r.product_name,
    r.gross_revenue,
    r.gross_rank,
    r.net_revenue,
    r.net_rank,
    ROUND(100 * r.net_revenue / NULLIF(r.category_revenue, 0), 2) AS revenue_share_pct,
    ROUND(100 * (r.price - r.avg_price) / NULLIF(r.avg_price, 0), 2) AS price_deviation_pct
FROM ranked AS r
JOIN public.category AS c ON c.category_id = r.category_id
ORDER BY c.category_name, r.net_rank, r.product_id;

-- 4. Ассортимент. Накопительная выручка от электроники с экспресс-доставкой.
-- При равной выручке порядок товаров определяется кодом.
WITH express_sales AS (
    SELECT
        p.product_id,
        p.product_name,
        SUM(p.price * (1 - s.discount * 0.01)) AS net_revenue
    FROM public.sales_record AS s
    JOIN public.product AS p ON p.product_sk = s.product_sk
    JOIN public.category AS c ON c.category_id = p.category_id
    JOIN public.shipping_method AS m ON m.shipping_method_id = s.shipping_method_id
    WHERE c.category_name = 'Electronics' AND m.method_name = 'Express'
    GROUP BY p.product_sk
)
SELECT
    product_id,
    product_name,
    net_revenue,
    SUM(net_revenue) OVER (
        ORDER BY net_revenue DESC, product_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS cumulative_revenue
FROM express_sales
ORDER BY net_revenue DESC, product_id;

-- 5. Логистика. Сравнить стоимость продажи, скидку и отклонение фактической
-- доставки от базового тарифа по регионам и способам доставки.
SELECT
    COALESCE(l.country, CASE WHEN l.city = 'Singapore' THEN 'Singapore'
                             ELSE 'Unknown' END) AS region,
    m.method_name AS shipping_method,
    ROUND(AVG(p.price * (1 - s.discount * 0.01)), 2) AS avg_order_value,
    ROUND(AVG(s.discount), 2) AS avg_discount,
    ROUND(AVG(s.shipping_cost), 2) AS avg_shipping_cost,
    m.base_cost,
    ROUND(AVG(s.shipping_cost) - m.base_cost, 2) AS shipping_cost_difference
FROM public.sales_record AS s
JOIN public.product AS p ON p.product_sk = s.product_sk
JOIN public.location AS l ON l.location_id = s.location_id
JOIN public.shipping_method AS m ON m.shipping_method_id = s.shipping_method_id
GROUP BY region, m.method_name, m.base_cost
ORDER BY region, shipping_method;

-- 6. Маркетинг. Сравнить чек, скидку и популярность по сезонному признаку,
-- возрасту, полу и товарной категории.
SELECT
    c.category_name,
    a.range_code AS age_range,
    g.gender_name,
    s.seasonality,
    ROUND(AVG(p.price * (1 - s.discount * 0.01)), 2) AS avg_order_value,
    ROUND(AVG(s.discount), 2) AS avg_discount,
    ROUND(AVG(s.popularity_index), 2) AS avg_popularity_index
FROM public.sales_record AS s
JOIN public.product AS p ON p.product_sk = s.product_sk
JOIN public.category AS c ON c.category_id = p.category_id
JOIN public.age_group AS a ON a.age_group_id = s.age_group_id
JOIN public.gender AS g ON g.gender_id = s.gender_id
GROUP BY c.category_name, a.range_code, g.gender_name, s.seasonality
ORDER BY c.category_name, age_range, g.gender_name, s.seasonality;

-- 7. Финансы. По каждой категории рассчитать скидки в деньгах,
-- среднюю ставку по продажам и выручку после скидок и расходов на доставку.
SELECT
    c.category_name,
    SUM(p.price * s.discount * 0.01) AS total_discount_amount,
    ROUND(AVG(p.tax_rate), 2) AS avg_tax_rate,
    SUM(p.price * (1 - s.discount * 0.01) - s.shipping_cost) AS revenue_after_shipping
FROM public.sales_record AS s
JOIN public.product AS p ON p.product_sk = s.product_sk
JOIN public.category AS c ON c.category_id = p.category_id
GROUP BY c.category_name
ORDER BY revenue_after_shipping DESC, c.category_name;
