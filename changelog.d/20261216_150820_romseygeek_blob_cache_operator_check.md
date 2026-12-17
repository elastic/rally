### Enhancements

* The `clear-blob-cache` and `reinstate-blob-cache-manifest` properties of the `search` and
  `esql` operations now stop the race with an error that says operator access is needed, when
  the Elasticsearch Serverless user is not an operator. Before, every request that used them
  failed against the internal API.
