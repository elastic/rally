### Bug Fixes

* Rally no longer hides a failed Docker source build behind `KeyError: 'Error'`. It now reports the build failure with the exit status and the last lines of `build.log`.
