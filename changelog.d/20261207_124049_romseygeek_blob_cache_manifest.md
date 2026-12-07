### Enhancements

* Add support for starting Elasticsearch Serverless benchmarks from a warmed blob cache. The new
  `capture-blob-cache-manifest` operation records the state of the blob caches under a name, and
  the new `reinstate-blob-cache-manifest` property of the `search` and `esql` operations puts the
  caches back into that state before each request, without including that time in the measured
  latency. Both need operator access and are ignored when the target is not Elasticsearch
  Serverless.

### Bug Fixes

* On Elasticsearch Serverless, the time spent clearing the blob cache with `clear-blob-cache`
  is no longer included in the latency and processing time of tasks that use a target throughput.
  It was already left out of the service time.
