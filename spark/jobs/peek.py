"""Look inside a Delta table: row count, counts by a column, sample rows.

Usage:  python peek.py <layer> <table> [group_by_column]
   e.g. python peek.py bronze events topic
"""

import sys

from common import get_spark, table_path

layer, name = sys.argv[1], sys.argv[2]
group_col = sys.argv[3] if len(sys.argv) > 3 else None

spark = get_spark("peek")
df = spark.read.format("delta").load(table_path(layer, name))
print(f"\n{layer}.{name}: {df.count():,} rows")
if group_col:
    df.groupBy(group_col).count().orderBy(group_col).show(truncate=False)
df.show(5, truncate=80)
spark.stop()
