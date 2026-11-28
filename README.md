# columnar-join

A fixed query over two Parquet files. Filter the fact table by a boolean flag, join it to a dimension table, and group counts and sums by the dimension group.

~~~sh
docker compose run --build --rm check
~~~

The test compares group results with a separate DuckDB query. It runs a per-row scalar path, a typed Arrow array path, and a hash join that spills both sides to disk under a fixed index budget. Null join keys never match. Duplicate keys contribute every matching pair. A null amount contributes to the joined row count but has no effect on the sum.
