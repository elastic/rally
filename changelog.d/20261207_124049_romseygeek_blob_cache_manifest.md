### Enhancements

* Add support for starting Elasticsearch Serverless benchmarks from a warmed blob cache. The new
  `capture-blob-cache-manifest` operation records the state of the blob caches under a name, and
  the new `reinstate-blob-cache-manifest` property of the `search` and `esql` operations puts the
  caches back into that state before each request, without including that time in the measured
  latency. The schedule of a task with a target throughput is shifted by the time it takes, so
  the reported throughput is the rate achieved including it. Both need operator access and are
  ignored when the target is not Elasticsearch Serverless. `reinstate-blob-cache-manifest` is not
  supported in a parallel stream of a `composite` operation. The optional `indices` property of
  `capture-blob-cache-manifest` limits the manifest, and so its reinstate, to the given indices.

### Bug Fixes

* On Elasticsearch Serverless, the time spent clearing the blob cache with `clear-blob-cache`
  is no longer included in the latency and processing time of tasks, and a task with a target
  throughput shifts its schedule by that time, so later requests do not inherit it as latency.
  It was already left out of the service time. The reported throughput is the rate achieved
  including it. In a parallel stream of a `composite` operation, where the time of overlapping
  clears cannot be told apart, it is still only left out of the service time, as before.
