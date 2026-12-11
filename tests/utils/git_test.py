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

import logging
import os
from unittest import mock

import pytest
from git import Repo

from esrally import exceptions
from esrally.utils import git


def commit(repo, *, date=None):
    file_name = os.path.join(repo.working_dir, "test")
    # creates an empty file
    with open(file_name, "wb"):
        pass
    repo.index.add([file_name])
    repo.index.commit("initial commit", commit_date=date)


@pytest.fixture(scope="class", autouse=True)
def setup(request, tmp_path_factory):
    cls = request.cls

    cls.local_remote_name = "remote_repo"
    cls.local_branch = "rally-unit-test-local-only-branch"
    cls.remote_branch = "rally-unit-test-remote-only-branch"
    cls.remote_branch_non_master = "rally-unit-test-remote-only-branch-non-master"
    cls.rebase_branch = "rally-unit-test-rebase-branch"

    cls.local_tmp_src_dir = str(tmp_path_factory.mktemp("rally-unit-test-local-dir"))
    cls.remote_tmp_src_dir = str(tmp_path_factory.mktemp("rally-unit-test-remote-dir"))
    cls.tmp_clone_dir = str(tmp_path_factory.mktemp("rally-unit-test-clone-dir"))

    # create tmp git repos
    # Some recent git versions default to `main` but old versions don't accept
    # --initial-branch. Until we migrate off Jenkins, let's default recent versions to
    # master too.
    try:
        cls.local_repo = Repo.init(cls.local_tmp_src_dir, initial_branch="master")
    except Exception:
        cls.local_repo = Repo.init(cls.local_tmp_src_dir)
    commit(cls.local_repo)
    cls.local_revision = cls.local_repo.heads["master"].commit.hexsha
    cls.local_repo.create_tag("local-tag-1", "HEAD")
    cls.local_repo.create_tag("local-tag-2", "HEAD")
    cls.local_repo.create_head(cls.local_branch, "HEAD")

    try:
        cls.remote_repo = Repo.init(cls.remote_tmp_src_dir, initial_branch="master")
    except Exception:
        cls.remote_repo = Repo.init(cls.remote_tmp_src_dir)
    commit(cls.remote_repo, date="2016-01-01 00:00:00+0000")
    cls.old_revision = cls.remote_repo.heads["master"].commit.hexsha
    commit(cls.remote_repo)
    cls.remote_branch_hash = cls.remote_repo.heads["master"].commit.hexsha
    cls.remote_repo.create_head(cls.remote_branch, "HEAD")

    # create branch not aligned with master
    non_master_branch = cls.remote_repo.create_head(cls.remote_branch_non_master, cls.old_revision)
    cls.remote_repo.head.reference = non_master_branch
    cls.remote_repo.head.reset(index=True, working_tree=True)
    commit(cls.remote_repo, date="2016-01-01 01:00:00+0000")
    cls.remote_branch_non_master_hash = cls.remote_repo.heads[cls.remote_branch_non_master].commit.hexsha
    commit(cls.remote_repo)

    cls.local_repo.create_remote(cls.local_remote_name, cls.remote_tmp_src_dir)
    cls.local_repo.remotes[cls.local_remote_name].fetch()


# pylint: disable=too-many-public-methods
class TestGit:
    @pytest.fixture
    def setup_teardown_rebase(self):
        # create branches on local and remote
        self.local_repo.create_head(self.rebase_branch, "HEAD")
        self.remote_repo.head.reference = self.remote_repo.create_head(self.rebase_branch, "HEAD")
        # create remote commit from which to rebase on in local
        commit(self.remote_repo)
        self.remote_commit_hash = self.remote_repo.heads[self.rebase_branch].commit.hexsha
        # run rebase
        yield
        # undo rebase
        self.local_repo.head.reset("ORIG_HEAD", hard=True)
        # checkout starting branches
        self.local_repo.head.reference = "master"
        self.remote_repo.head.reference = "master"

        # delete branches
        self.local_repo.delete_head(self.rebase_branch, force=True)
        self.remote_repo.delete_head(self.rebase_branch, force=True)

    def test_is_git_working_copy(self):
        # this test is assuming that nobody stripped the git repo info in their Rally working copy
        assert not git.is_working_copy(os.path.dirname(self.local_tmp_src_dir))
        assert git.is_working_copy(self.local_tmp_src_dir)

    def test_is_branch(self):
        # only remote
        assert git.is_branch(self.local_tmp_src_dir, identifier=self.remote_branch)

        # only local
        assert git.is_branch(self.local_tmp_src_dir, identifier=self.local_branch)

        # both remote, and local
        assert git.is_branch(self.local_tmp_src_dir, identifier="master")

    def test_is_not_branch_tags(self):
        assert not git.is_branch(self.local_tmp_src_dir, identifier="2.6.0")

    def test_is_not_branch_commit_hash(self):
        # rally's initial commit :-)
        assert not git.is_branch(self.local_tmp_src_dir, identifier="bd368741951c643f9eb1958072c316e493c15b96")

    def test_list_remote_branches(self):
        assert self.remote_branch in git.branches(self.local_tmp_src_dir, remote=True)

    def test_list_local_branches(self):
        assert self.local_branch in git.branches(self.local_tmp_src_dir, remote=False)

    def test_list_tags(self):
        assert git.tags(self.local_tmp_src_dir) == ["local-tag-1", "local-tag-2"]

    @mock.patch("esrally.utils.process.run_subprocess_with_output")
    @mock.patch("esrally.utils.process.run_subprocess_with_logging")
    def test_git_version_too_old(self, run_subprocess_with_logging, run_subprocess):
        # any non-zero return value will do
        run_subprocess_with_logging.return_value = 64
        run_subprocess.return_value = "1.0.0"

        with pytest.raises(exceptions.SystemSetupError) as exc:
            git.head_revision("/src")
        assert exc.value.args[0] == "Your git version is [1.0.0] but Rally requires at least git 1.9. Please update git."
        run_subprocess_with_logging.assert_called_with("git -C /src --version", level=logging.DEBUG, timeout=git.GIT_TIMEOUT)

    @mock.patch("esrally.utils.process.run_subprocess_with_logging")
    @mock.patch("shutil.which", return_value=None)
    def test_git_not_installed(self, which, run_subprocess_with_logging):
        for operation in (lambda: git.head_revision("/src"), lambda: git.clone("/src", remote="/remote")):
            with pytest.raises(exceptions.SystemSetupError) as exc:
                operation()
            assert exc.value.args[0] == "Rally requires git but it is not installed. Please install git 1.9 or newer."
        which.assert_called_with("git")
        run_subprocess_with_logging.assert_not_called()

    def test_clone_successful(self):
        git.clone(self.tmp_clone_dir, remote=self.remote_tmp_src_dir)
        assert git.is_working_copy(self.tmp_clone_dir)
        assert not git.is_partial_clone(self.tmp_clone_dir)

    @mock.patch("esrally.utils.process.run_subprocess_with_logging")
    def test_clone_with_object_filter(self, run_subprocess_with_logging):
        run_subprocess_with_logging.return_value = 0
        remote = "https://github.com/elastic/rally-tracks"
        git.clone(self.tmp_clone_dir, remote=remote, object_filter=git.BLOB_NONE_FILTER)
        run_subprocess_with_logging.assert_called_once_with(
            f"git clone --filter=blob:none {remote} {self.tmp_clone_dir}", timeout=git.GIT_TIMEOUT
        )

    @pytest.mark.parametrize(
        "output,expected_version,expected_support",
        [
            (["git version 2.54.0 (Apple Git-157)"], (2, 54, 0), True),
            (["git version 2.22.0"], (2, 22, 0), True),
            (["git version 2.21.4"], (2, 21, 4), False),
            (["git version 1.9"], (1, 9, 0), False),
            (["something unexpected"], None, False),
            ([], None, False),
        ],
    )
    @mock.patch("esrally.utils.process.run_subprocess_with_output")
    def test_version_and_partial_clone_support(self, run_subprocess_with_output, output, expected_version, expected_support):
        run_subprocess_with_output.return_value = output
        assert git.version() == expected_version
        assert git.supports_partial_clone() == expected_support
        run_subprocess_with_output.assert_called_with("git --version")

    @pytest.mark.skipif(not git.supports_partial_clone(), reason="installed git does not support partial clones")
    def test_partial_clone_fetches_missing_objects_lazily(self, tmp_path):
        # a branch whose tree contains a blob that no other branch has, so a partial clone has to fetch it on checkout
        branch = "rally-unit-test-partial-clone-branch"
        original_head = self.remote_repo.head.reference
        self.remote_repo.head.reference = self.remote_repo.create_head(branch, "master")
        self.remote_repo.head.reset(index=True, working_tree=True)
        unique_file = os.path.join(self.remote_repo.working_dir, "only-on-partial-clone-branch")
        with open(unique_file, "w") as f:
            f.write("unique content")
        self.remote_repo.index.add([unique_file])
        self.remote_repo.index.commit("partial clone test commit")
        self.remote_repo.head.reference = original_head
        self.remote_repo.head.reset(index=True, working_tree=True)
        # local clones ignore --filter unless they go through the file:// transport and the server allows filtering
        self.remote_repo.git.config("uploadpack.allowFilter", "true")
        try:
            clone_dir = str(tmp_path / "partial-clone")
            git.clone(clone_dir, remote=f"file://{self.remote_tmp_src_dir}", object_filter=git.BLOB_NONE_FILTER)

            assert git.is_partial_clone(clone_dir)
            # the checked out branch is complete, the other branch is missing its unique blob
            assert git.missing_objects(clone_dir, ref=f"origin/{original_head.name}") == 0
            assert git.missing_objects(clone_dir, ref=f"origin/{branch}") == 1
            # all of Rally's regular operations keep working against a partial clone
            git.fetch(clone_dir, remote="origin")
            assert branch in git.branches(clone_dir, remote=True)
            git.checkout(clone_dir, branch=branch)
            assert git.current_branch(clone_dir) == branch
            assert git.missing_objects(clone_dir, ref=f"origin/{branch}") == 0
        finally:
            self.remote_repo.git.config("--unset", "uploadpack.allowFilter")
            self.remote_repo.delete_head(branch, force=True)

    @mock.patch("time.sleep")
    def test_clone_with_error(self, sleep):
        remote = "/this/remote/doesnt/exist"
        with pytest.raises(exceptions.SupplyError) as exc:
            git.clone(self.tmp_clone_dir, remote=remote)
        assert exc.value.args[0] == f"Could not clone from [{remote}] to [{self.tmp_clone_dir}]"

    @mock.patch("time.sleep")
    @mock.patch("shutil.rmtree")
    @mock.patch("esrally.utils.process.run_subprocess_with_logging")
    def test_clone_retries_until_exhausted(self, run_subprocess_with_logging, rmtree, sleep):
        run_subprocess_with_logging.return_value = -9
        remote = "https://github.com/elastic/rally-tracks"
        with pytest.raises(exceptions.SupplyError) as exc:
            git.clone(self.tmp_clone_dir, remote=remote)
        assert exc.value.args[0] == f"Could not clone from [{remote}] to [{self.tmp_clone_dir}]"
        run_subprocess_with_logging.assert_called_with(f"git clone {remote} {self.tmp_clone_dir}", timeout=git.GIT_TIMEOUT)
        assert run_subprocess_with_logging.call_count == git.GIT_RETRIES
        # the partial clone is cleaned up between attempts, but not after the final failure
        assert rmtree.call_count == git.GIT_RETRIES - 1

    @mock.patch("time.sleep")
    @mock.patch("shutil.rmtree")
    @mock.patch("esrally.utils.process.run_subprocess_with_logging")
    def test_clone_retries_then_succeeds(self, run_subprocess_with_logging, rmtree, sleep):
        # fail once, then succeed
        run_subprocess_with_logging.side_effect = [-9, 0]
        remote = "https://github.com/elastic/rally-tracks"
        git.clone(self.tmp_clone_dir, remote=remote)
        assert run_subprocess_with_logging.call_count == 2
        assert rmtree.call_count == 1

    def test_fetch_successful(self):
        git.fetch(self.local_tmp_src_dir, remote=self.local_remote_name)

    @mock.patch("time.sleep")
    def test_fetch_with_error(self, sleep):
        with pytest.raises(exceptions.SupplyError) as exc:
            git.fetch(self.local_tmp_src_dir, remote="this-remote-doesnt-actually-exist")
        assert exc.value.args[0] == "Could not fetch source tree from [this-remote-doesnt-actually-exist]"

    @mock.patch("time.sleep")
    @mock.patch("esrally.utils.process.run_subprocess_with_logging")
    def test_fetch_retries_until_exhausted(self, run_subprocess_with_logging, sleep):
        # the @probed decorator first runs a `git --version` probe which must succeed
        run_subprocess_with_logging.side_effect = lambda cmd, **kwargs: 0 if "--version" in cmd else -9
        with pytest.raises(exceptions.SupplyError):
            git.fetch(self.local_tmp_src_dir, remote="origin")
        fetch_calls = [c for c in run_subprocess_with_logging.call_args_list if "fetch" in c.args[0]]
        assert len(fetch_calls) == git.GIT_RETRIES

    @mock.patch("time.sleep")
    @mock.patch("esrally.utils.process.run_subprocess_with_logging")
    def test_fetch_retries_then_succeeds(self, run_subprocess_with_logging, sleep):
        fetch_results = [-9, 0]
        run_subprocess_with_logging.side_effect = lambda cmd, **kwargs: 0 if "--version" in cmd else fetch_results.pop(0)
        git.fetch(self.local_tmp_src_dir, remote="origin")
        fetch_calls = [c for c in run_subprocess_with_logging.call_args_list if "fetch" in c.args[0]]
        assert len(fetch_calls) == 2

    def test_checkout_successful(self):
        git.checkout(self.local_tmp_src_dir, branch=self.local_branch)
        assert git.current_branch(self.local_tmp_src_dir) == self.local_branch

    def test_checkout_with_error(self):
        branch = "this-branch-doesnt-actually-exist"
        with pytest.raises(exceptions.SupplyError) as exc:
            git.checkout(self.local_tmp_src_dir, branch=branch)
        assert exc.value.args[0] == f"Could not checkout [{branch}]. Do you have uncommitted changes?"

    def test_checkout_revision(self):
        # minimum 'core.abbrev' is to return 7 char prefixes
        git.checkout_revision(self.local_tmp_src_dir, revision=self.local_revision)
        assert git.head_revision(self.local_tmp_src_dir).startswith(self.local_revision[:7])

    def test_remote_url(self, tmp_path):
        repo = Repo.init(str(tmp_path))
        repo.create_remote("origin", "https://example.org/a.git")
        assert git.remote_url(str(tmp_path), remote="origin") == "https://example.org/a.git"

    def test_remote_url_missing_remote(self, tmp_path):
        Repo.init(str(tmp_path))
        assert git.remote_url(str(tmp_path), remote="origin") is None

    def test_checkout_branch(self):
        git.checkout_branch(self.local_tmp_src_dir, remote=self.local_remote_name, branch=self.remote_branch)
        assert git.head_revision(self.local_tmp_src_dir).startswith(self.remote_branch_hash[0:7])

    def test_head_revision(self):
        # minimum 'core.abbrev' is to return 7 char prefixes
        git.checkout(self.local_tmp_src_dir, branch="master")
        assert git.head_revision(self.local_tmp_src_dir).startswith(self.local_revision[:7])

    def test_pull_ts(self):
        # minimum 'core.abbrev' is to return 7 char prefixes
        git.pull_ts(
            self.local_tmp_src_dir,
            "2016-01-01T110000Z",
            remote=self.local_remote_name,
            branch=self.remote_branch_non_master,
            default_branch="master",
        )
        assert git.head_revision(self.local_tmp_src_dir).startswith(self.remote_branch_non_master_hash)

    def test_rebase(self, setup_teardown_rebase):
        # fetch required first to get remote branch
        git.fetch(self.local_tmp_src_dir, remote=self.local_remote_name)
        git.rebase(self.local_tmp_src_dir, remote=self.local_remote_name, branch=self.rebase_branch)
        # minimum 'core.abbrev' is to return 7 char prefixes
        assert git.head_revision(self.local_tmp_src_dir).startswith(self.remote_commit_hash[0:7])

    def test_pull_rebase(self, setup_teardown_rebase):
        git.pull(self.local_tmp_src_dir, remote=self.local_remote_name, branch=self.rebase_branch)
        # minimum 'core.abbrev' is to return 7 char prefixes
        assert git.head_revision(self.local_tmp_src_dir).startswith(self.remote_commit_hash[0:7])
