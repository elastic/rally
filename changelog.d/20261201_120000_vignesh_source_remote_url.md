### Bug Fixes

* Fail with a descriptive error when the `origin` remote of an existing Elasticsearch source checkout does not match the configured `remote.repo.url`, instead of silently benchmarking sources from the wrong repository. The error explains how to fix it by deleting the checkout or correcting the remote.
