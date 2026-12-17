### Breaking Changes

* Rally now rejects `request_timeout` in `--client-options` and `--telemetry-client-options`. Use `timeout` instead. `request_timeout` was never documented and was replaced by the default `timeout:60` in comma-separated client options.

### Bug Fixes

* `--client-options` given as JSON (e.g. for multiple clusters) now use the documented default `timeout:60` instead of the client's default of 10 seconds.
