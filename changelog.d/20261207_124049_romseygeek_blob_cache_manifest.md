### Enhancements

* Add support for starting Elasticsearch Serverless benchmarks from a warmed blob cache. The new
  `capture-blob-cache-manifest` operation records the state of the blob caches under a name, and
  the new `reinstate-blob-cache-manifest` property of the `search` and `esql` operations puts the
  caches back into that state before each request, without including that time in the measured
  latency. Both need operator access and are ignored when the target is not Elasticsearch
  Serverless.
