from pathlib import Path
import pandas as pd

RAW_DATA_DIR = Path(__file__).resolve().parent / "data" / "raw"


def inspect_raw_datasets() -> None:
    csv_files = sorted(RAW_DATA_DIR.glob("*.csv"))

    if not csv_files:
        print(f"No CSV files found in {RAW_DATA_DIR}")
        return

    print("=" * 60)
    print("COMMERCE LAKE — RAW DATA INVENTORY")
    print("=" * 60)
    inventory_summary = []

    for file_path in csv_files:
        df = pd.read_csv(file_path)

        table_name = file_path.stem
        row_count = len(df)
        col_count = len(df.columns)
        null_cols = df.isnull().sum()
        cols_with_nulls = null_cols[null_cols > 0].to_dict()

        inventory_summary.append(
            {
                "Table Name": table_name,
                "Rows": row_count,
                "Columns": col_count,
                "Cols with Nulls": len(cols_with_nulls),
            }
        )

        print(f"\n--- Table: {table_name} ---")
        print(f"Shape: {row_count:,} rows x {col_count} columns")
        print("\nColumns & Types:")
        print(df.dtypes)
        if cols_with_nulls:
            print("\nMissing Values Count:")
            for col, count in cols_with_nulls.items():
                pct = (count / row_count) * 100
                print(f"  - {col}: {count:,} missing ({pct:.2f}%)")
        else:
            print("\nMissing Values: None")
        print("-" * 60)

    summary_df = pd.DataFrame(inventory_summary)
    print("\n\nOVERALL DATASET SUMMARY:")
    print(summary_df.to_string(index=False))


if __name__ == "__main__":
    inspect_raw_datasets()
