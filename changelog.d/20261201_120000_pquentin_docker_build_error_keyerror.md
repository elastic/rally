### Bug Fixes

* Fix a failed Docker source build being reported as `KeyError: 'Error'`, which hid the build failure. Rally now reports the container's exit status and the last lines of `build.log`.
