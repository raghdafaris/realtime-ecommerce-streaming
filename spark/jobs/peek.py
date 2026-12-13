"""Look inside a Delta table: row count, counts by a column, sample rows.

Usage:  python peek.py <layer> <table> [group_by_column|-] [rows]
   e.g. python peek.py bronze events topic
"""

import sys

from common import get_spark, table_path

layer, name = sys.argv[1], sys.argv[2]
group_col = sys.argv[3] if len(sys.argv) > 3 and sys.argv[3] != "-" else None

spark = get_spark("peek")
df = spark.read.format("delta").load(table_path(layer, name))
print(f"\n{layer}.{name}: {df.count():,} rows")
if group_col:
    df.groupBy(group_col).count().orderBy(group_col).show(truncate=False)
if "window_start" in df.columns:
    df = df.orderBy(df.window_start.desc())
df.show(int(sys.argv[4]) if len(sys.argv) > 4 else 5, truncate=80)
spark.stop()
