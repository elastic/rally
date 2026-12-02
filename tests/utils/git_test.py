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

    def test_ensure_remote_url_unchanged(self, tmp_path):
        repo = Repo.init(str(tmp_path))
        repo.create_remote("origin", "https://example.org/a.git")
        assert not git.ensure_remote_url(str(tmp_path), remote="origin", url="https://example.org/a.git")
        assert repo.remotes.origin.url == "https://example.org/a.git"

    def test_ensure_remote_url_changed(self, tmp_path):
        repo = Repo.init(str(tmp_path))
        repo.create_remote("origin", "https://example.org/a.git")
        assert git.ensure_remote_url(str(tmp_path), remote="origin", url="https://example.org/b.git")
        assert repo.remotes.origin.url == "https://example.org/b.git"

    def test_ensure_remote_url_missing_remote(self, tmp_path):
        repo = Repo.init(str(tmp_path))
        assert git.ensure_remote_url(str(tmp_path), remote="origin", url="https://example.org/b.git")
        assert repo.remotes.origin.url == "https://example.org/b.git"

    @mock.patch("esrally.utils.process.run_subprocess_with_logging")
    def test_ensure_remote_url_with_error(self, run_subprocess_with_logging):
        run_subprocess_with_logging.side_effect = [0, 1]  # version probe, then remote add
        with pytest.raises(exceptions.SupplyError) as exc:
            git.ensure_remote_url(self.tmp_clone_dir, remote="no-such-remote", url="https://example.org/b.git")
        assert exc.value.args[0].startswith("Could not point remote [no-such-remote]")

    @pytest.mark.parametrize("dirname", ["replacement repo", "it's a repo"])
    def test_ensure_remote_url_local_path_with_special_characters(self, tmp_path, dirname):
        remote_dir = tmp_path / dirname
        remote_dir.mkdir()
        Repo.init(str(remote_dir))
        repo = Repo.init(str(tmp_path / "src"))
        repo.create_remote("origin", "https://example.org/a.git")
        assert git.ensure_remote_url(str(tmp_path / "src"), remote="origin", url=str(remote_dir))
        assert repo.remotes.origin.url == str(remote_dir)

    def test_ensure_remote_url_widens_single_branch_refspec(self, tmp_path):
        upstream = Repo.init(str(tmp_path / "upstream"), initial_branch="main")
        upstream.git.commit("--allow-empty", "-m", "base")
        replacement = Repo.clone_from(str(tmp_path / "upstream"), str(tmp_path / "replacement"))
        replacement.git.checkout("-b", "fork-only")
        replacement.git.commit("--allow-empty", "-m", "fork commit")

        src = str(tmp_path / "src")
        Repo.clone_from(str(tmp_path / "upstream"), src, single_branch=True, branch="main")
        assert git.ensure_remote_url(src, remote="origin", url=str(tmp_path / "replacement"))
        git.fetch(src, remote="origin")
        assert git.is_branch(src, identifier="fork-only")
        git.checkout_branch(src, remote="origin", branch="fork-only")
        assert git.head_revision(src) == replacement.head.commit.hexsha

    def test_reset_branch_drops_commits_of_previous_remote(self, tmp_path):
        old = Repo.init(str(tmp_path / "old"), initial_branch="main")
        old.git.commit("--allow-empty", "-m", "base")
        src = str(tmp_path / "src")
        clone = Repo.clone_from(str(tmp_path / "old"), src)
        old.git.commit("--allow-empty", "-m", "only on old remote")
        git.fetch(src, remote="origin")
        git.rebase(src, remote="origin", branch="main")
        old_tip = clone.head.commit.hexsha

        new = Repo.init(str(tmp_path / "new"), initial_branch="main")
        new.git.commit("--allow-empty", "-m", "unrelated history")
        assert git.ensure_remote_url(src, remote="origin", url=str(tmp_path / "new"))
        git.fetch(src, remote="origin")
        git.reset_branch(src, remote="origin", branch="main")

        assert git.head_revision(src) == new.head.commit.hexsha
        assert git.current_branch(src) == "main"
        assert git.head_revision(src) != old_tip

    @mock.patch("esrally.utils.process.run_subprocess_with_logging")
    def test_reset_branch_with_error(self, run_subprocess_with_logging):
        run_subprocess_with_logging.side_effect = [0, 1]  # version probe, then checkout
        with pytest.raises(exceptions.SupplyError) as exc:
            git.reset_branch(self.tmp_clone_dir, remote="origin", branch="main")
        assert exc.value.args[0].startswith("Could not reset branch [main]")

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
