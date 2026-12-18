### Breaking Changes

* The unit of time metrics in the summary report (cumulative shard times, GC times and ingest pipeline time) is no longer fixed per metric: it now varies from row to row, in the CSV value column as well as in the markdown and console output. Tools that parse the summary report must read the unit column instead of assuming minutes or seconds.

### Enhancements

* The summary report now picks the time unit (`ms`, `s`, `min` or `h`, up to hours) from each value for cumulative shard times, GC times and ingest pipeline time, instead of always using minutes or seconds. The min, median and max per-shard values of a metric share the same unit.
