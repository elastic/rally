### Bug Fixes

* `request-timeout`, `ignore`, `headers` and `opaque-id` now apply to every request of a task. In searches and in `esql`, `esql-profile`, `raw-request`, `restore-snapshot` and `run-until` operations, only the first request of a task used them, so later requests ran with the client's default timeout.
