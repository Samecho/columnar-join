# columnar-join

A fixed query over two Parquet files. Filter the fact table by a boolean flag, join it to a dimension table, and group counts and sums by the dimension group.

The row, batch and spill paths all matched DuckDB on both datasets, including **13.7 million** joined rows in the skewed case. On the even input, the batch path took **25.4 ms** and the spill path took **67.4 ms**. Spilling cut the join index from **1,080,000 to 24,552 bytes** and wrote **2.85 MiB** of intermediate rows.

![Row, batch and spill comparison for even and skewed inputs](results/join.png)

~~~sh
docker compose run --build --rm check
~~~

CTest generates both inputs, runs a separate DuckDB SQL query, and runs each execution path three times. The comparison includes nulls, duplicate join keys and a hot key. The results and a plot appear in `out/`. [Raw measurements](results/run.json).

## Execution

The row path fetches Arrow scalars for each column and row. The batch path reads typed arrays from each `RecordBatch` and looks at their validity bits. Both paths use the same hash index and aggregation. Null join keys never match. Duplicate keys contribute every matching pair. A null amount contributes to `COUNT(*)`, and a group with no valid amounts returns a null sum.

The spill path partitions both sides into 16 files per side. It loads as many build rows from one partition as the budget allows, hashes them, then scans that partition's probe file. The probe file is scanned again for each build chunk. This handles a single hot key even when all its build rows land in the same partition.

The 24 KiB budget covers the join index and its bucket array. Arrow batches, output groups and file buffers also use memory. The chart reports whole-process RSS separately. With skew, the spill path scanned 53 probe chunks instead of 48 and was still faster than the batch path in this run. The measurements do not isolate the source of that speedup.

The container includes Linux `perf`. On a host with access to hardware counters, run:

~~~sh
docker compose run --rm check perf stat -e task-clock,cycles,instructions,cache-misses -- build/columnar batch out/even/dimension.parquet out/even/fact.parquet
~~~

The recorded run used Docker Desktop on an i7-14700F. With the container-permitted perf session, Linux reported task-clock time but marked cycles, instructions and cache misses unsupported. The chart uses wall time from a monotonic clock and peak RSS from the query process's Linux `VmHWM`. [Perf sample](results/perf.csv).

Built with C++20, Apache Arrow and Parquet. [Arrow RecordBatch](https://arrow.apache.org/docs/cpp/tables.html).
