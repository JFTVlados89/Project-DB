BEGIN;

DO $$
DECLARE
    role_name text;
BEGIN
    FOREACH role_name IN ARRAY ARRAY[
        'ecommerce_analyst', 'inventory_manager', 'sales_operator', 'db_admin'
    ] LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('CREATE ROLE %I LOGIN', role_name);
        END IF;
    END LOOP;
END;
$$;

ALTER ROLE ecommerce_analyst LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
ALTER ROLE inventory_manager LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
ALTER ROLE sales_operator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
ALTER ROLE db_admin LOGIN NOSUPERUSER NOCREATEDB CREATEROLE NOREPLICATION NOBYPASSRLS;

REVOKE ALL ON SCHEMA public
    FROM PUBLIC, ecommerce_analyst, inventory_manager, sales_operator, db_admin;
REVOKE ALL ON ALL TABLES IN SCHEMA public
    FROM PUBLIC, ecommerce_analyst, inventory_manager, sales_operator, db_admin;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public
    FROM PUBLIC, ecommerce_analyst, inventory_manager, sales_operator, db_admin;

REVOKE EXECUTE ON FUNCTION
    public.fn_calculate_product_risk(bigint, smallint),
    public.fn_calculate_product_risk(bigint, integer),
    public.fn_audit_log(),
    public.fn_validate_sales_record(),
    public.fn_protect_audit_log()
    FROM PUBLIC, ecommerce_analyst, inventory_manager, sales_operator, db_admin;

GRANT USAGE ON SCHEMA public TO ecommerce_analyst, inventory_manager, sales_operator;

GRANT SELECT ON public.category TO ecommerce_analyst, sales_operator;
GRANT SELECT (shipping_method_id, method_name) ON public.shipping_method
    TO ecommerce_analyst, inventory_manager;

GRANT SELECT ON public.v_sales_anonymized, public.v_product_analytics,
    public.mv_sales_analytics TO ecommerce_analyst;

GRANT SELECT, INSERT, UPDATE ON public.product, public.category, public.supplier
    TO inventory_manager;
GRANT USAGE, SELECT ON SEQUENCE public.product_product_sk_seq,
    public.category_category_id_seq TO inventory_manager;

GRANT SELECT (
    category_name, shipping_method, seasonality, stock_status,
    total_orders, unique_products, gross_revenue, net_revenue,
    total_discount_amount, avg_discount, avg_order_value, avg_popularity_index,
    avg_return_rate
) ON public.mv_sales_analytics TO inventory_manager;

GRANT SELECT, INSERT, UPDATE ON public.sales_record TO sales_operator;
GRANT USAGE, SELECT ON SEQUENCE public.sales_record_sale_id_seq TO sales_operator;
GRANT SELECT ON public.shipping_method, public.location, public.age_group,
    public.gender, public.v_product_ops TO sales_operator;

GRANT ALL PRIVILEGES ON SCHEMA public TO db_admin;
GRANT ALL PRIVILEGES ON public.category, public.supplier, public.location,
    public.age_group, public.gender, public.shipping_method, public.product,
    public.sales_record TO db_admin;
GRANT ALL PRIVILEGES ON SEQUENCE public.category_category_id_seq,
    public.location_location_id_seq, public.age_group_age_group_id_seq,
    public.gender_gender_id_seq, public.shipping_method_shipping_method_id_seq,
    public.product_product_sk_seq, public.sales_record_sale_id_seq TO db_admin;
GRANT SELECT ON public.v_product_analytics, public.v_product_ops,
    public.v_sales_anonymized, public.audit_log TO db_admin;
GRANT EXECUTE ON FUNCTION public.fn_calculate_product_risk(bigint, smallint),
    public.fn_calculate_product_risk(bigint, integer) TO db_admin;

ALTER MATERIALIZED VIEW public.mv_sales_analytics OWNER TO db_admin;

GRANT pg_read_all_stats TO db_admin;
DO $$
BEGIN
    IF to_regclass('public.pg_stat_statements') IS NOT NULL THEN
        GRANT SELECT ON public.pg_stat_statements TO db_admin;
    END IF;
END;
$$;

SET LOCAL ROLE ecommerce_analyst;
SELECT region, city, shipping_cost_range FROM public.v_sales_anonymized LIMIT 1;
DO $$
BEGIN
    PERFORM 1 FROM public.sales_record LIMIT 1;
    RAISE EXCEPTION 'Аналитик получил прямой доступ к sales_record';
EXCEPTION WHEN insufficient_privilege THEN
    RAISE NOTICE 'ecommerce_analyst: %', SQLERRM;
END;
$$;
RESET ROLE;

SET LOCAL ROLE inventory_manager;
SELECT category_name, SUM(total_orders) AS sales_count
FROM public.mv_sales_analytics
GROUP BY category_name ORDER BY category_name;
DO $$
BEGIN
    PERFORM age_range FROM public.mv_sales_analytics LIMIT 1;
    RAISE EXCEPTION 'Менеджеру доступен возраст покупателей';
EXCEPTION WHEN insufficient_privilege THEN
    RAISE NOTICE 'inventory_manager: %', SQLERRM;
END;
$$;
RESET ROLE;

SET LOCAL ROLE sales_operator;
SELECT product_id, price, stock_level FROM public.v_product_ops LIMIT 1;
DO $$
BEGIN
    PERFORM supplier_id FROM public.product LIMIT 1;
    RAISE EXCEPTION 'Оператору доступны поставщики товаров';
EXCEPTION WHEN insufficient_privilege THEN
    RAISE NOTICE 'sales_operator: %', SQLERRM;
END;
$$;
RESET ROLE;

SET LOCAL ROLE db_admin;
SELECT COUNT(*) AS audit_events FROM public.audit_log;
DO $$
BEGIN
    IF has_table_privilege(current_user, 'public.audit_log',
                           'INSERT, UPDATE, DELETE, TRUNCATE') THEN
        RAISE EXCEPTION 'Администратору доступны изменения audit_log';
    END IF;
    DELETE FROM public.audit_log WHERE FALSE;
    RAISE EXCEPTION 'Администратору доступно удаление из audit_log';
EXCEPTION WHEN insufficient_privilege THEN
    RAISE NOTICE 'db_admin: %', SQLERRM;
END;
$$;
RESET ROLE;

COMMIT;
