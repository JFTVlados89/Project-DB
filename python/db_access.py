def check_data_quality(df: pd.DataFrame) -> None:
    """Проверка качества исходного датасета (Этап 6, п. 6 ТЗ)."""
    print(f"Всего строк в CSV: {len(df):,}")

    # Проверяем, есть ли пустые значения (NULL / NaN) в любом из 16 столбцов
    nulls = df.isnull().sum()
    nulls = nulls[nulls > 0]
    if nulls.empty:
        print("Пропуски (NULL): не обнаружены.")
    else:
        print("Обнаружены пропуски:\n", nulls)

    # Проверяем количество дубликатов и уникальных справочных кодов
    full_dups = df.duplicated().sum()
    print(f"Полных дубликатов строк: {full_dups}")
    print(f"Уникальных Product ID: {df['Product ID'].nunique():,}")
    print(f"Уникальных Supplier ID: {df['Supplier ID'].nunique():,}")