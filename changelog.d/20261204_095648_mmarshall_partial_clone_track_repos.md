### Enhancements

* Clone track and team repositories with `git clone --filter=blob:none` so that only the files of the branch in use are downloaded instead of the full history. Files of other branches are fetched on demand when they are checked out. Set `repository.partial.clone = false` in the `system` section of `rally.ini` to clone full repositories, e.g. to prepare a checkout for `--offline` use across several branches.
