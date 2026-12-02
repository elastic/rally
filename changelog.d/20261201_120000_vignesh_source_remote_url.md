### Bug Fixes

* Use the configured `remote.repo.url` when the Elasticsearch source checkout was cloned from a different URL, so that branches and revisions that only exist on the new remote can be found. When `latest` is requested after such a switch, the local branch is reset to the new remote instead of being rebased, and the fetch refspec is widened so that single-branch checkouts can see other branches.
