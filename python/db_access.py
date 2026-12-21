import argparse
import io
import os
import sys
from pathlib import Path

import pandas as pd
import psycopg
from dotenv import load_dotenv
from sqlalchemy import URL, create_engine
from sqlalchemy.exc import SQLAlchemyError


PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")
load_dotenv(PROJECT_ROOT / "python" / ".env")

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "localhost"),
    "port": int(os.getenv("DB_PORT", "5432")),
    "dbname": os.getenv("DB_NAME", "project_db"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres"),
}

def find_csv_path() -> Path:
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
    return psycopg.connect(**DB_CONFIG, connect_timeout=10)


def check_data_quality(df: pd.DataFrame) -> None:
    required = {
        "Product ID", "Product Name", "Category", "Supplier ID", "Price",
        "Tax Rate", "Stock Level", "Return Rate", "Customer Age Group",
        "Customer Gender", "Shipping Method", "Customer Location", "Discount",
        "Shipping Cost", "Seasonality", "Popularity Index",
    }
    missing = required.difference(df.columns)
    if missing:
        raise ValueError(f"В CSV отсутствуют столбцы: {', '.join(sorted(missing))}.")
    if df.empty:
        raise ValueError("CSV не содержит строк для загрузки.")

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
    for key in ("Product ID", "Supplier ID"):
        repeats = df[key].duplicated().sum()
        print(f"Повторных вхождений ключа {key}: {repeats:,} (для справочника оставляем одно).")
    if any(column in required for column in nulls.index):
        raise ValueError("В CSV есть пропуски в обязательных полях.")


def _copy_dataframe(cur: psycopg.Cursor, table_name: str, columns: list[str], df: pd.DataFrame) -> None:
    buffer = io.StringIO()
    df[columns].to_csv(buffer, index=False, header=False, na_rep="\\N")
    buffer.seek(0)
    cols_sql = ", ".join(columns)
    with cur.copy(f"COPY {table_name} ({cols_sql}) FROM STDIN WITH (FORMAT csv, NULL '\\N')") as copy:
        while chunk := buffer.read(1024 * 1024):
            copy.write(chunk)


def load_dataset_to_db(csv_path: Path | None = None) -> None:
    """Загрузка CSV через временные таблицы (ETL Staging & Upsert).

    Проверяем CSV и загружаем данные через COPY. Повторы в справочниках
    пропускаем через ON CONFLICT DO NOTHING. Если продажи уже есть,
    повторно их не загружаем.
    """
    target_csv = csv_path or find_csv_path()
    print(f"Чтение CSV-файла: {target_csv}")
    df = pd.read_csv(target_csv)
    check_data_quality(df)

    with connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_advisory_xact_lock(25440, 22)")
            cur.execute("SELECT EXISTS (SELECT 1 FROM public.sales_record)")
            if cur.fetchone()[0]:
                print("В sales_record уже есть строки. Повторная загрузка фактов пропущена.")
                return

            suppliers_df = pd.DataFrame({"supplier_id": sorted(df["Supplier ID"].unique())})
            cur.execute("CREATE TEMP TABLE tmp_supplier (supplier_id CHAR(4)) ON COMMIT DROP;")
            _copy_dataframe(cur, "tmp_supplier", ["supplier_id"], suppliers_df)
            cur.execute("""
                INSERT INTO supplier (supplier_id)
                SELECT supplier_id FROM tmp_supplier
                ON CONFLICT (supplier_id) DO NOTHING;
            """)
            print(f"Загружено поставщиков: {len(suppliers_df)}")

            cur.execute("SELECT category_name, category_id FROM category;")
            category_map = dict(cur.fetchall())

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
            print(f"Загрузка {len(sales_df):,} записей в sales_record через COPY...")
            _copy_dataframe(cur, "sales_record", sales_cols, sales_df)

        conn.commit()
    print("Загрузка завершена успешно!")


def get_product_sales(product_id: str) -> list[tuple]:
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


def register_sale_transaction(
    *,
    product_id: str,
    quantity: int,
    location_id: int,
    age_group_id: int,
    gender_id: int,
    shipping_method_id: int,
    discount: int,
    shipping_cost: float,
    seasonality: bool,
    popularity_index: int,
    conn: psycopg.Connection | None = None,
) -> bool:
    owns_connection = conn is None
    connection = conn or connect_db()
    try:
        if quantity <= 0:
            raise ValueError("Количество товара должно быть положительным числом.")
        with connection.cursor() as cur:
            cur.execute(
                "SELECT product_sk, stock_level FROM product WHERE product_id = %s FOR UPDATE",
                (product_id,),
            )
            product = cur.fetchone()
            if product is None:
                raise ValueError(f"Товар {product_id!r} не найден.")
            product_sk, stock_level = product
            if stock_level < quantity:
                raise ValueError(f"Недостаточно товара на складе: доступно {stock_level}, запрошено {quantity}.")
            cur.execute(
                """INSERT INTO sales_record
                   (product_sk, location_id, age_group_id, gender_id, shipping_method_id,
                    discount, shipping_cost, seasonality, popularity_index)
                   VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s) RETURNING sale_id""",
                (product_sk, location_id, age_group_id, gender_id, shipping_method_id,
                 discount, shipping_cost, seasonality, popularity_index),
            )
            sale_id = cur.fetchone()[0]
            cur.execute(
                "UPDATE product SET stock_level = stock_level - %s WHERE product_sk = %s RETURNING stock_level",
                (quantity, product_sk),
            )
            new_stock = cur.fetchone()[0]
        connection.commit()
        print(f"Продажа {sale_id} сохранена. Остаток {product_id}: {new_stock}.")
        return True
    except psycopg.Error as exc:
        connection.rollback()
        print(f"Ошибка продажи. Выполнен ROLLBACK: {exc}", file=sys.stderr)
        return False
    except Exception:
        connection.rollback()
        raise
    finally:
        if owns_connection:
            connection.close()


def demo_transactions() -> None:
    with connect_db() as conn:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT product_id, stock_level FROM product
                WHERE stock_level >= 2 ORDER BY product_id LIMIT 1
            """)
            product = cur.fetchone()
            cur.execute("SELECT location_id FROM location ORDER BY location_id LIMIT 1")
            location = cur.fetchone()
            cur.execute("SELECT age_group_id FROM age_group ORDER BY age_group_id LIMIT 1")
            age = cur.fetchone()
            cur.execute("SELECT gender_id FROM gender ORDER BY gender_id LIMIT 1")
            gender = cur.fetchone()
            cur.execute("SELECT shipping_method_id FROM shipping_method ORDER BY shipping_method_id LIMIT 1")
            shipping = cur.fetchone()
        if not all((product, location, age, gender, shipping)):
            raise RuntimeError("Для демонстрации нужен товар с остатком от 2 единиц и заполненные справочники.")
        starting_stock = product[1]
        params = dict(
            product_id=product[0], quantity=1, location_id=location[0], age_group_id=age[0],
            gender_id=gender[0], shipping_method_id=shipping[0], discount=0,
            shipping_cost=0, seasonality=False, popularity_index=50, conn=conn,
        )
        print("Демонстрация успешной продажи:")
        if not register_sale_transaction(**params):
            raise RuntimeError("Демонстрационная успешная продажа не прошла.")
        with conn.cursor() as cur:
            cur.execute("SELECT stock_level FROM product WHERE product_id = %s", (product[0],))
            stock_after_sale = cur.fetchone()[0]
        if stock_after_sale != starting_stock - 1:
            raise RuntimeError(
                f"Остаток после продажи должен уменьшиться на 1: было {starting_stock}, стало {stock_after_sale}."
            )
        print(f"Проверка остатка пройдена: {starting_stock} -> {stock_after_sale}.")

        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM sales_record")
            sales_before_bad_attempt = cur.fetchone()[0]
            cur.execute("SELECT stock_level FROM product WHERE product_id = %s", (product[0],))
            stock_before_bad_attempt = cur.fetchone()[0]
        print("Демонстрация ошибочной продажи (discount=101; ожидается ROLLBACK):")
        params["discount"] = 101
        if register_sale_transaction(**params):
            raise RuntimeError("Некорректная продажа неожиданно прошла.")
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM sales_record")
            sales_after_bad_attempt = cur.fetchone()[0]
            cur.execute("SELECT stock_level FROM product WHERE product_id = %s", (product[0],))
            stock_after_bad_attempt = cur.fetchone()[0]
        if sales_after_bad_attempt != sales_before_bad_attempt or stock_after_bad_attempt != stock_before_bad_attempt:
            raise RuntimeError("После ошибочной продажи изменились данные; ROLLBACK не прошёл.")
        print("Ожидаемый ROLLBACK подтверждён.")


def export_mart_to_csv(output_path: str | Path | None = None) -> pd.DataFrame:
    password = os.getenv("ANALYTICS_DB_PASSWORD")
    if not password:
        raise ValueError("Задайте ANALYTICS_DB_PASSWORD для роли ecommerce_analyst.")

    config = DB_CONFIG | {"user": "ecommerce_analyst", "password": password}
    url = URL.create(
        "postgresql+psycopg",
        username=config["user"],
        password=config["password"],
        host=config["host"],
        port=config["port"],
        database=config["dbname"],
    )
    engine = create_engine(url, connect_args={"connect_timeout": 10})
    try:
        with engine.connect() as conn:
            role = conn.exec_driver_sql("SELECT current_user").scalar_one()
            if role != "ecommerce_analyst":
                raise RuntimeError(f"Ожидалась роль ecommerce_analyst, получена {role}.")
            frame = pd.read_sql_query("SELECT * FROM public.mv_sales_analytics", conn, coerce_float=False)
    finally:
        engine.dispose()

    output = Path(output_path) if output_path is not None else PROJECT_ROOT / "data" / "mv_sales_analytics_export.csv"
    output.parent.mkdir(parents=True, exist_ok=True)
    frame.to_csv(output, index=False, encoding="utf-8-sig")
    print(f"Роль подключения: {role}")
    print(f"df.shape: {frame.shape}")
    print("df.head():")
    print(frame.head().to_string(index=False))
    print(f"CSV сохранён: {output}")
    return frame


def main() -> int:
    parser = argparse.ArgumentParser(description="Доступ к PostgreSQL для Project-DB")
    commands = parser.add_subparsers(dest="command")
    loader = commands.add_parser("load-dataset", help="Загрузить исходный CSV")
    loader.add_argument("csv_path", nargs="?", type=Path)
    product = commands.add_parser("get-product", help="Показать товар и количество продаж")
    product.add_argument("product_id")
    commands.add_parser("demo-transactions", help="Проверить продажу и откат на тестовой базе")
    export = commands.add_parser("export-mart", help="Выгрузить витрину под ролью аналитика")
    export.add_argument("output_path", nargs="?", type=Path)
    args = parser.parse_args()
    try:
        if args.command is None:
            load_dataset_to_db()
            print("Контрольная выборка по товару P6879:", get_product_sales("P6879"))
        elif args.command == "load-dataset":
            load_dataset_to_db(args.csv_path)
        elif args.command == "get-product":
            print(get_product_sales(args.product_id))
        elif args.command == "demo-transactions":
            demo_transactions()
        elif args.command == "export-mart":
            export_mart_to_csv(args.output_path)
    except (OSError, ValueError, RuntimeError, psycopg.Error, SQLAlchemyError) as exc:
        print(f"Операция не выполнена: {exc}", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
