# Licensed to Elasticsearch B.V. under one or more contributor
# license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright
# ownership. Elasticsearch B.V. licenses this file to you under
# the Apache License, Version 2.0 (the "License"); you may
# not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# 	http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

import random
from unittest import mock

import pytest

from esrally import exceptions
from esrally.utils import repo


# pylint: disable=too-many-public-methods
class TestRallyRepository:
    @mock.patch("esrally.utils.io.exists", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    def test_fails_in_offline_mode_if_not_a_git_repo(self, is_working_copy, exists):
        is_working_copy.return_value = False
        exists.return_value = True

        with pytest.raises(exceptions.SystemSetupError) as exc:
            repo.RallyRepository(
                remote_url=None,
                root_dir="/rally-resources",
                repo_name="unit-test",
                resource_name="unittest-resources",
                offline=True,
            )

        assert exc.value.args[0] == (
            "[/rally-resources/unit-test] must be a git repository.\n\nPlease run:\ngit -C /rally-resources/unit-test init"
        )

    @mock.patch("esrally.utils.io.exists", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    def test_fails_in_offline_mode_if_not_existing(self, is_working_copy, exists):
        is_working_copy.return_value = False
        exists.return_value = False

        with pytest.raises(exceptions.SystemSetupError) as exc:
            repo.RallyRepository(
                remote_url=None,
                root_dir="/rally-resources",
                repo_name="unit-test",
                resource_name="unittest-resources",
                offline=True,
            )

        assert exc.value.args[0] == "Expected a git repository at [/rally-resources/unit-test] but the directory does not exist."

    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    def test_does_nothing_if_working_copy_present(self, is_working_copy):
        is_working_copy.return_value = True

        r = repo.RallyRepository(
            remote_url=None,
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=True,
        )

        assert not r.remote

    @mock.patch("esrally.utils.git.supports_partial_clone", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.clone", autospec=True)
    def test_clones_initially(self, clone, is_working_copy, supports_partial_clone):
        is_working_copy.return_value = False
        supports_partial_clone.return_value = True

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        assert r.remote

        clone.assert_called_with(
            src="/rally-resources/unit-test",
            remote="git@gitrepos.example.org/rally-resources",
            object_filter="blob:none",
        )

    @mock.patch("esrally.utils.git.version", autospec=True)
    @mock.patch("esrally.utils.git.supports_partial_clone", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.clone", autospec=True)
    def test_clones_fully_if_git_is_too_old(self, clone, is_working_copy, supports_partial_clone, version):
        is_working_copy.return_value = False
        supports_partial_clone.return_value = False
        version.return_value = (2, 17, 0)

        repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        clone.assert_called_with(
            src="/rally-resources/unit-test",
            remote="git@gitrepos.example.org/rally-resources",
            object_filter=None,
        )

    @mock.patch("esrally.utils.git.supports_partial_clone", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.clone", autospec=True)
    def test_clones_fully_if_partial_clone_is_disabled(self, clone, is_working_copy, supports_partial_clone):
        is_working_copy.return_value = False
        supports_partial_clone.return_value = True

        repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
            partial_clone=False,
        )

        supports_partial_clone.assert_not_called()
        clone.assert_called_with(
            src="/rally-resources/unit-test",
            remote="git@gitrepos.example.org/rally-resources",
            object_filter=None,
        )

    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch", autospec=True)
    def test_fetches_if_already_cloned(self, fetch, is_working_copy):
        is_working_copy.return_value = True

        repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        fetch.assert_called_with(src="/rally-resources/unit-test", remote="origin")

    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch")
    def test_does_not_fetch_if_suppressed(self, fetch, is_working_copy):
        is_working_copy.return_value = True

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
            fetch=False,
        )

        assert r.remote

        assert fetch.call_count == 0

    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch")
    def test_ignores_fetch_errors(self, fetch, is_working_copy):
        fetch.side_effect = exceptions.SupplyError("Testing error")
        is_working_copy.return_value = True

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )
        # no exception during the call - we reach this here
        assert r.remote

        fetch.assert_called_with(src="/rally-resources/unit-test", remote="origin")

    @mock.patch("esrally.utils.git.is_partial_clone", new=lambda *args, **kwargs: False)
    @mock.patch("esrally.utils.git.head_revision")
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch", autospec=True)
    @mock.patch("esrally.utils.git.branches", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    @mock.patch("esrally.utils.git.rebase", autospec=True)
    def test_updates_from_remote(self, rebase, checkout, branches, fetch, is_working_copy, head_revision):
        branches.return_value = ["1", "2", "5", "master"]
        is_working_copy.return_value = True
        head_revision.return_value = "123a"

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=random.choice([True, False]),
        )

        r.update(distribution_version="1.7.3")

        branches.assert_called_with("/rally-resources/unit-test", remote=True)
        rebase.assert_called_with("/rally-resources/unit-test", remote="origin", branch="1")
        checkout.assert_called_with("/rally-resources/unit-test", branch="1")

    @mock.patch("esrally.utils.git.is_partial_clone", new=lambda *args, **kwargs: False)
    @mock.patch("esrally.utils.git.head_revision")
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch", autospec=True)
    @mock.patch("esrally.utils.git.branches", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    @mock.patch("esrally.utils.git.rebase")
    @mock.patch("esrally.utils.git.current_branch")
    def test_updates_locally(self, curr_branch, rebase, checkout, branches, fetch, is_working_copy, head_revision):
        curr_branch.return_value = "5"
        branches.return_value = ["1", "2", "5", "master"]
        is_working_copy.return_value = True
        head_revision.return_value = "123a"

        r = repo.RallyRepository(
            remote_url=None,
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        r.update(distribution_version="6.0.0")

        branches.assert_called_with("/rally-resources/unit-test", remote=False)
        assert rebase.call_count == 0
        checkout.assert_called_with("/rally-resources/unit-test", branch="master")

    @mock.patch("esrally.utils.git.is_partial_clone", new=lambda *args, **kwargs: False)
    @mock.patch("esrally.utils.git.head_revision")
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch", autospec=True)
    @mock.patch("esrally.utils.git.tags", autospec=True)
    @mock.patch("esrally.utils.git.branches", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    @mock.patch("esrally.utils.git.rebase")
    @mock.patch("esrally.utils.git.current_branch")
    def test_fallback_to_tags(self, curr_branch, rebase, checkout, branches, tags, fetch, is_working_copy, head_revision):
        curr_branch.return_value = "master"
        branches.return_value = ["5", "master"]
        tags.return_value = ["v1", "v1.7", "v2"]
        is_working_copy.return_value = True
        head_revision.return_value = "123a"

        r = repo.RallyRepository(
            remote_url=None,
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        r.update(distribution_version="1.7.4")

        branches.assert_called_with("/rally-resources/unit-test", remote=False)
        assert rebase.call_count == 0
        tags.assert_called_with("/rally-resources/unit-test")
        checkout.assert_called_with("/rally-resources/unit-test", branch="v1.7")

    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch", autospec=True)
    @mock.patch("esrally.utils.git.tags", autospec=True)
    @mock.patch("esrally.utils.git.branches", autospec=True)
    @mock.patch("esrally.utils.git.checkout")
    @mock.patch("esrally.utils.git.rebase")
    def test_does_not_update_unknown_branch_remotely(self, rebase, checkout, branches, tags, fetch, is_working_copy):
        branches.return_value = ["1", "2", "5", "master"]
        tags.return_value = []
        is_working_copy.return_value = True

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        assert r.remote

        with pytest.raises(exceptions.SystemSetupError) as exc:
            r.update(distribution_version="4.0.0")

        assert exc.value.args[0] == "Cannot find unittest-resources for distribution version 4.0.0"

        calls = [
            # first try to find it remotely...
            mock.call("/rally-resources/unit-test", remote=True),
            # ... then fallback to local
            mock.call("/rally-resources/unit-test", remote=False),
        ]

        branches.assert_has_calls(calls)
        tags.assert_called_with("/rally-resources/unit-test")
        assert checkout.call_count == 0
        assert rebase.call_count == 0

    @mock.patch("esrally.utils.git.head_revision")
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch", autospec=True)
    @mock.patch("esrally.utils.git.tags", autospec=True)
    @mock.patch("esrally.utils.git.branches", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    @mock.patch("esrally.utils.git.rebase")
    @mock.patch("esrally.utils.git.current_branch")
    def test_does_not_update_unknown_branch_remotely_local_fallback(
        self, curr_branch, rebase, checkout, branches, tags, fetch, is_working_copy, head_revision
    ):
        curr_branch.return_value = "master"
        # we have only "master" remotely but a few more branches locally
        branches.side_effect = ["5", ["1", "2", "5", "master"]]
        tags.return_value = []
        is_working_copy.return_value = True
        head_revision.retun_value = "123a"

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        r.update(distribution_version="1.7.3")

        calls = [
            # first try to find it remotely...
            mock.call("/rally-resources/unit-test", remote=True),
            # ... then fallback to local
            mock.call("/rally-resources/unit-test", remote=False),
        ]

        branches.assert_has_calls(calls)
        assert tags.call_count == 0
        checkout.assert_called_with("/rally-resources/unit-test", branch="1")
        assert rebase.call_count == 0

    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch", autospec=True)
    @mock.patch("esrally.utils.git.tags", autospec=True)
    @mock.patch("esrally.utils.git.branches", autospec=True)
    @mock.patch("esrally.utils.git.checkout")
    @mock.patch("esrally.utils.git.rebase")
    def test_does_not_update_unknown_branch_locally(self, rebase, checkout, branches, tags, fetch, is_working_copy):
        branches.return_value = ["1", "2", "5", "master"]
        tags.return_value = []
        is_working_copy.return_value = True

        r = repo.RallyRepository(
            remote_url=None,
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        with pytest.raises(exceptions.SystemSetupError) as exc:
            r.update(distribution_version="4.0.0")

        assert exc.value.args[0] == "Cannot find unittest-resources for distribution version 4.0.0"

        branches.assert_called_with("/rally-resources/unit-test", remote=False)
        assert checkout.call_count == 0
        assert rebase.call_count == 0

    @pytest.mark.parametrize(
        "revision, expected",
        [
            ("abcdef1234567890abcdef1234567890abcdef12", True),  # full SHA
            ("abcdef1", True),  # short SHA (7 chars)
            ("ffffff1", False),  # short SHA mismatch
            ("abcdef", False),  # too short for prefix matching, falls back to exact
        ],
        ids=["full_sha", "short_sha", "mismatch", "too_short_prefix"],
    )
    @mock.patch("esrally.utils.git.head_revision")
    @mock.patch("esrally.utils.git.is_branch")
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    def test_correct_revision_sha(self, is_working_copy, is_branch, head_revision, revision, expected):
        is_working_copy.return_value = True
        is_branch.return_value = False
        head_revision.return_value = "abcdef1234567890abcdef1234567890abcdef12"

        r = repo.RallyRepository(
            remote_url=None,
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=True,
        )

        assert r.correct_revision(revision) == expected

    @mock.patch("esrally.utils.git.current_branch")
    @mock.patch("esrally.utils.git.is_branch")
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    def test_correct_revision_with_branch(self, is_working_copy, is_branch, current_branch):
        is_working_copy.return_value = True
        is_branch.return_value = True
        current_branch.return_value = "main"

        r = repo.RallyRepository(
            remote_url=None,
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=True,
        )

        assert r.correct_revision("main")
        assert not r.correct_revision("other-branch")

    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    def test_checkout_revision(self, checkout, fetch, is_working_copy):
        is_working_copy.return_value = True

        r = repo.RallyRepository(
            remote_url=None,
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        r.checkout("abcdef123")

        checkout.assert_called_with("/rally-resources/unit-test", branch="abcdef123")

    @mock.patch("esrally.utils.git.missing_objects", autospec=True)
    @mock.patch("esrally.utils.git.is_partial_clone", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    def test_offline_checkout_fails_if_partial_clone_misses_objects(self, checkout, is_working_copy, is_partial_clone, missing_objects):
        is_working_copy.return_value = True
        is_partial_clone.return_value = True
        missing_objects.return_value = 3

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=True,
        )

        with pytest.raises(exceptions.SystemSetupError) as exc:
            r.checkout("7.12")

        assert exc.value.args[0].startswith(
            "Cannot check out [7.12] in [/rally-resources/unit-test] in offline mode: it is a partial clone and [3] objects (files and "
            "directories) of [7.12] have not been downloaded yet."
        )
        missing_objects.assert_called_once_with("/rally-resources/unit-test", ref="7.12")
        checkout.assert_not_called()

    @mock.patch("esrally.utils.git.missing_objects", autospec=True)
    @mock.patch("esrally.utils.git.is_partial_clone", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    def test_offline_checkout_succeeds_if_partial_clone_has_objects(self, checkout, is_working_copy, is_partial_clone, missing_objects):
        is_working_copy.return_value = True
        is_partial_clone.return_value = True
        missing_objects.return_value = 0

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=True,
        )

        r.checkout("7.12")

        checkout.assert_called_with("/rally-resources/unit-test", branch="7.12")

    @mock.patch("esrally.utils.git.missing_objects", autospec=True)
    @mock.patch("esrally.utils.git.is_partial_clone", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    def test_offline_checkout_does_not_probe_full_clone(self, checkout, is_working_copy, is_partial_clone, missing_objects):
        is_working_copy.return_value = True
        is_partial_clone.return_value = False

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=True,
        )

        r.checkout("7.12")

        missing_objects.assert_not_called()
        checkout.assert_called_with("/rally-resources/unit-test", branch="7.12")

    @mock.patch("esrally.utils.git.missing_objects", autospec=True)
    @mock.patch("esrally.utils.git.is_partial_clone", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.fetch", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    def test_online_checkout_does_not_probe_partial_clone(self, checkout, fetch, is_working_copy, is_partial_clone, missing_objects):
        is_working_copy.return_value = True

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=False,
        )

        r.checkout("7.12")

        is_partial_clone.assert_not_called()
        missing_objects.assert_not_called()
        checkout.assert_called_with("/rally-resources/unit-test", branch="7.12")

    @mock.patch("esrally.utils.git.head_revision")
    @mock.patch("esrally.utils.git.missing_objects", autospec=True)
    @mock.patch("esrally.utils.git.is_partial_clone", autospec=True)
    @mock.patch("esrally.utils.git.is_working_copy", autospec=True)
    @mock.patch("esrally.utils.git.branches", autospec=True)
    @mock.patch("esrally.utils.git.checkout", autospec=True)
    @mock.patch("esrally.utils.git.rebase", autospec=True)
    def test_offline_update_checks_remote_branch_of_partial_clone(
        self, rebase, checkout, branches, is_working_copy, is_partial_clone, missing_objects, head_revision
    ):
        branches.return_value = ["1", "2", "5", "master"]
        is_working_copy.return_value = True
        is_partial_clone.return_value = True
        missing_objects.return_value = 7
        head_revision.return_value = "123a"

        r = repo.RallyRepository(
            remote_url="git@gitrepos.example.org/rally-resources",
            root_dir="/rally-resources",
            repo_name="unit-test",
            resource_name="unittest-resources",
            offline=True,
        )

        with pytest.raises(exceptions.SystemSetupError) as exc:
            r.update(distribution_version="5.0.0")

        assert "[7] objects (files and directories) of [origin/5] have not been downloaded yet" in exc.value.args[0]
        # the local branch is rebased on the remote one, so the remote one is what has to be complete
        missing_objects.assert_called_once_with("/rally-resources/unit-test", ref="origin/5")
        checkout.assert_not_called()
        rebase.assert_not_called()
