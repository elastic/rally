### Breaking Changes

* Remove the "Heap used for segments", "doc values", "terms", "norms", "points" and "stored fields" lines from the summary and comparison reports, and stop recording the corresponding `segments_*_memory_in_bytes` metrics. Elasticsearch 8.0 and later always report zero for them.
