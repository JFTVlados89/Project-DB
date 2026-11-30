import io
import os
from pathlib import Path
import pandas as pd
import psycopg


DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "project_db"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres"),
}

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def find_csv_path() -> Path:
    """Ищет CSV-файл датасета в папке data/ или в корне проекта."""
    candidates = [
        PROJECT_ROOT / "data" / "diversified_ecommerce_dataset.csv",
        PROJECT_ROOT / "data" / "diversified_ecommerce_dataset_3.csv",
        PROJECT_ROOT / "diversified_ecommerce_dataset.csv",
        PROJECT_ROOT / "diversified_ecommerce_dataset_3.csv",
    ]
    for path in candidates:
        if path.exists():
            return path
    raise FileNotFoundError(
        "CSV-файл датасета не найден! Положи его в папку data/ "
        "(например, data/diversified_ecommerce_dataset.csv)."
    )


def connect_db() -> psycopg.Connection:
    """Создаёт подключение к PostgreSQL (Этап 6, п. 1 ТЗ)."""
    return psycopg.connect(**DB_CONFIG)


def check_data_quality(df: pd.DataFrame) -> None:
    """Проверка качества исходного датасета (Этап 6, п. 6 ТЗ)."""
    print(f"Всего строк в CSV: {len(df):,}")

    nulls = df.isnull().sum()
    nulls = nulls[nulls > 0]
    if nulls.empty:
        print("Пропуски (NULL): не обнаружены.")
    else:
        print("Обнаружены пропуски:\n", nulls)

    full_dups = df.duplicated().sum()
    print(f"Полных дубликатов строк: {full_dups}")
    print(f"Уникальных Product ID: {df['Product ID'].nunique():,}")
    print(f"Уникальных Supplier ID: {df['Supplier ID'].nunique():,}")


def _copy_dataframe(cur: psycopg.Cursor, table_name: str, columns: list[str], df: pd.DataFrame) -> None:
    """Быстрая пакетная загрузка DataFrame в таблицу PostgreSQL через поток COPY."""
    buffer = io.StringIO()
    df[columns].to_csv(buffer, index=False, header=False, na_rep="\\N")
    buffer.seek(0)
    cols_sql = ", ".join(columns)
    with cur.copy(f"COPY {table_name} ({cols_sql}) FROM STDIN WITH (FORMAT csv, NULL '\\N')") as copy:
        while chunk := buffer.read(1024 * 1024):
            copy.write(chunk)


def load_dataset_to_db(csv_path: Path | None = None) -> None:
    """ETL-переливка 1 000 000 записей из CSV в нормализованную схему PostgreSQL (Этап 6, п. 5, 7 ТЗ)."""
    target_csv = csv_path or find_csv_path()
    print(f"Чтение CSV-файла: {target_csv}")
    df = pd.read_csv(target_csv)
    check_data_quality(df)

    with connect_db() as conn:
        with conn.cursor() as cur:
            # 1. Загружаем 900 уникальных поставщиков в таблицу supplier
            suppliers_df = pd.DataFrame({"supplier_id": sorted(df["Supplier ID"].unique())})
            cur.execute("CREATE TEMP TABLE tmp_supplier (supplier_id CHAR(4)) ON COMMIT DROP;")
            _copy_dataframe(cur, "tmp_supplier", ["supplier_id"], suppliers_df)
            cur.execute("""
                INSERT INTO supplier (supplier_id)
                SELECT supplier_id FROM tmp_supplier
                ON CONFLICT (supplier_id) DO NOTHING;
            """)
            print(f"Загружено поставщиков: {len(suppliers_df)}")

            # 2. Вычитываем из БД числовые ID категорий
            cur.execute("SELECT category_name, category_id FROM category;")
            category_map = dict(cur.fetchall())

            # 3. Убираем дубликаты по Product ID и загружаем 9 000 уникальных товаров в product
            products_df = df.drop_duplicates(subset=["Product ID"], keep="first").copy()
            products_df["product_id"] = products_df["Product ID"]
            products_df["product_name"] = products_df["Product Name"]
            products_df["category_id"] = products_df["Category"].map(category_map)
            products_df["supplier_id"] = products_df["Supplier ID"]
            products_df["price"] = products_df["Price"]
            products_df["tax_rate"] = products_df["Tax Rate"]
            products_df["stock_level"] = products_df["Stock Level"]
            products_df["return_rate"] = products_df["Return Rate"]

            cur.execute("""
                CREATE TEMP TABLE tmp_product (
                    product_id CHAR(5),
                    product_name VARCHAR(50),
                    category_id SMALLINT,
                    supplier_id CHAR(4),
                    price NUMERIC(10,2),
                    tax_rate SMALLINT,
                    stock_level SMALLINT,
                    return_rate NUMERIC(5,2)
                ) ON COMMIT DROP;
            """)
            prod_cols = [
                "product_id", "product_name", "category_id", "supplier_id",
                "price", "tax_rate", "stock_level", "return_rate",
            ]
            _copy_dataframe(cur, "tmp_product", prod_cols, products_df)
            cur.execute("""
                INSERT INTO product (
                    product_id, product_name, category_id, supplier_id,
                    price, tax_rate, stock_level, return_rate
                )
                SELECT
                    product_id, product_name, category_id, supplier_id,
                    price, tax_rate, stock_level, return_rate
                FROM tmp_product
                ON CONFLICT (product_id) DO NOTHING;
            """)
            print(f"Загружено уникальных товаров: {len(products_df)}")

            # 4. Собираем словари соответствия "текст из CSV -> числовой ID из БД"
            cur.execute("SELECT TRIM(product_id), product_sk FROM product;")
            product_map = dict(cur.fetchall())

            cur.execute("SELECT age_group_id, range_code FROM age_group;")
            age_map = {code: gid for gid, code in cur.fetchall()}

            cur.execute("SELECT gender_id, gender_name FROM gender;")
            gender_map = {name: gid for gid, name in cur.fetchall()}

            cur.execute("SELECT shipping_method_id, method_name FROM shipping_method;")
            ship_map = {name: sid for sid, name in cur.fetchall()}

            cur.execute("SELECT location_id, city, country FROM location;")
            loc_map = {}
            for lid, city, country in cur.fetchall():
                raw_key = f"{city}, {country}" if country else city
                loc_map[raw_key] = lid

            # 5. Защита от повторной вставки 1 000 000 строк при перезапуске скрипта
            cur.execute("SELECT COUNT(*) FROM sales_record;")
            existing_sales = cur.fetchone()[0]
            if existing_sales > 0:
                print(f"В таблице sales_record уже есть {existing_sales:,} записей. Повторная загрузка пропущена.")
                return

            sales_df = pd.DataFrame({
                "product_sk": df["Product ID"].map(product_map),
                "location_id": df["Customer Location"].map(loc_map),
                "age_group_id": df["Customer Age Group"].map(age_map),
                "gender_id": df["Customer Gender"].map(gender_map),
                "shipping_method_id": df["Shipping Method"].map(ship_map),
                "discount": df["Discount"],
                "shipping_cost": df["Shipping Cost"],
                "seasonality": df["Seasonality"].map({"Yes": True, "No": False}),
                "popularity_index": df["Popularity Index"],
            })

            sales_cols = [
                "product_sk", "location_id", "age_group_id", "gender_id",
                "shipping_method_id", "discount", "shipping_cost",
                "seasonality", "popularity_index",
            ]
            print("Загрузка 1 000 000 записей в sales_record через COPY...")
            _copy_dataframe(cur, "sales_record", sales_cols, sales_df)

        conn.commit()
    print("Загрузка завершена успешно!")


def get_product_sales(product_id: str) -> list[tuple]:
    """Параметризованный SELECT-запрос по коду товара через %s (Этап 6, п. 2 ТЗ)."""
    query = """
        SELECT p.product_id, p.product_name, p.price, COUNT(s.sale_id) AS sales_count
        FROM product p
        LEFT JOIN sales_record s ON s.product_sk = p.product_sk
        WHERE p.product_id = %s
        GROUP BY p.product_id, p.product_name, p.price;
    """
    with connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute(query, (product_id,))
            return cur.fetchall()


def export_mart_to_csv(output_path: str = "sales_analytics_mart.csv") -> pd.DataFrame:
    """Выгрузка материализованной витрины mv_sales_analytics в pandas DataFrame и CSV (Этап 6, п. 4 ТЗ)."""
    with connect_db() as conn:
        df = pd.read_sql_query("SELECT * FROM mv_sales_analytics;", conn)
    df.to_csv(output_path, index=False)
    return df


if __name__ == "__main__":
    load_dataset_to_db()
    print("Контрольная выборка по товару P6879:", get_product_sales("P6879"))