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
import string
import sys

from esrally import exceptions
from esrally.utils import console, git, io, versions


class RallyRepository:
    """
    Manages Rally resources (e.g. teams or tracks).
    """

    def __init__(self, remote_url, root_dir, repo_name, resource_name, offline, fetch=True, partial_clone=True):
        """
        :param partial_clone: Clone with ``--filter=blob:none`` so only the files of the checked out branch are downloaded
          (default: True). Files of other branches are fetched on demand, which needs network access. Ignored if the installed
          git is too old for partial clones.
        """
        # If no URL is found, we consider this a local only repo (but still require that it is a git repo)
        self.url = remote_url
        self.remote = self.url is not None and self.url.strip() != ""
        self.repo_dir = os.path.join(root_dir, repo_name)
        self.resource_name = resource_name
        self.offline = offline
        self.logger = logging.getLogger(__name__)
        self.revision = None
        if self.remote and not self.offline and fetch:
            # a normal git repo with a remote
            if not git.is_working_copy(self.repo_dir):
                git.clone(src=self.repo_dir, remote=self.url, object_filter=self._clone_filter(partial_clone))
            else:
                try:
                    git.fetch(src=self.repo_dir, remote="origin")
                except exceptions.SupplyError as e:
                    console.warn(
                        "Could not update %s. Continuing with your locally available state. Original error: %s\n"
                        % (self.resource_name, e.message)
                    )
        else:
            if not git.is_working_copy(self.repo_dir):
                if io.exists(self.repo_dir):
                    raise exceptions.SystemSetupError(
                        "[{src}] must be a git repository.\n\nPlease run:\ngit -C {src} init".format(src=self.repo_dir)
                    )
                raise exceptions.SystemSetupError(f"Expected a git repository at [{self.repo_dir}] but the directory does not exist.")

    def _clone_filter(self, partial_clone):
        if not partial_clone:
            return None
        if not git.supports_partial_clone():
            self.logger.info(
                "git [%s] is too old for partial clones (need %s). Cloning %s with full history.",
                git.version(),
                ".".join(str(c) for c in git.PARTIAL_CLONE_MIN_VERSION),
                self.resource_name,
            )
            return None
        return git.BLOB_NONE_FILTER

    def _ensure_available_offline(self, ref):
        """
        A partial clone fetches files lazily on checkout. Offline, that fails halfway through and leaves a broken working copy,
        so check first and fail with a clear message instead.
        """
        if not self.offline or not git.is_partial_clone(self.repo_dir):
            return
        missing = git.missing_objects(self.repo_dir, ref=ref)
        if missing > 0:
            raise exceptions.SystemSetupError(
                f"Cannot check out [{ref}] in [{self.repo_dir}] in offline mode: it is a partial clone and [{missing}] objects "
                f"(files and directories) of [{ref}] have not been downloaded yet. Run Rally once with network access to fetch "
                f"them, or clone the {self.resource_name} repository without the partial clone filter (see "
                f"`repository.partial.clone` in the `system` section of rally.ini)."
            )

    def update(self, distribution_version):
        try:
            if self.remote:
                branch = versions.best_match(git.branches(self.repo_dir, remote=self.remote), distribution_version)
                if branch:
                    # Allow uncommitted changes iff we do not have to change the branch
                    self.logger.info(
                        "Checking out [%s] in [%s] for distribution version [%s].", branch, self.repo_dir, distribution_version
                    )
                    # the local branch gets rebased on the remote one below, so the remote one is what needs to be available
                    self._ensure_available_offline(f"origin/{branch}")
                    git.checkout(self.repo_dir, branch=branch)
                    self.logger.info("Rebasing on [%s] in [%s] for distribution version [%s].", branch, self.repo_dir, distribution_version)
                    try:
                        git.rebase(self.repo_dir, remote="origin", branch=branch)
                        self.revision = git.head_revision(self.repo_dir)
                    except exceptions.SupplyError:
                        self.logger.exception("Cannot rebase due to local changes in [%s]", self.repo_dir)
                        console.warn(
                            "Local changes in [%s] prevent %s update from remote. Please commit your changes."
                            % (self.repo_dir, self.resource_name)
                        )
                    return
                else:
                    msg = "Could not find %s remotely for distribution version [%s]. Trying to find %s locally." % (
                        self.resource_name,
                        distribution_version,
                        self.resource_name,
                    )
                    self.logger.warning(msg)
            branch = versions.best_match(git.branches(self.repo_dir, remote=False), distribution_version)
            if branch:
                if git.current_branch(self.repo_dir) != branch:
                    self.logger.info(
                        "Checking out [%s] in [%s] for distribution version [%s].", branch, self.repo_dir, distribution_version
                    )
                    self._ensure_available_offline(branch)
                    git.checkout(self.repo_dir, branch=branch)
                    self.revision = git.head_revision(self.repo_dir)
            else:
                self.logger.info(
                    "No local branch found for distribution version [%s] in [%s]. Checking tags.", distribution_version, self.repo_dir
                )
                tag = self._find_matching_tag(distribution_version)
                if tag:
                    self.logger.info(
                        "Checking out tag [%s] in [%s] for distribution version [%s].", tag, self.repo_dir, distribution_version
                    )
                    self._ensure_available_offline(tag)
                    git.checkout(self.repo_dir, branch=tag)
                    self.revision = git.head_revision(self.repo_dir)
                else:
                    raise exceptions.SystemSetupError(
                        "Cannot find %s for distribution version %s" % (self.resource_name, distribution_version)
                    )
        except exceptions.SupplyError as e:
            tb = sys.exc_info()[2]
            raise exceptions.DataError("Cannot update %s in [%s] (%s)." % (self.resource_name, self.repo_dir, e.message)).with_traceback(tb)

    def _find_matching_tag(self, distribution_version):
        tags = git.tags(self.repo_dir)
        for version in versions.variants_of(distribution_version):
            # tags have a "v" prefix by convention.
            tag_candidate = f"v{version}"
            if tag_candidate in tags:
                return tag_candidate
        return None

    def checkout(self, revision):
        self.logger.info("Checking out revision [%s] in [%s].", revision, self.repo_dir)
        self._ensure_available_offline(revision)
        git.checkout(self.repo_dir, branch=revision)

    def correct_revision(self, revision):
        if git.is_branch(self.repo_dir, revision):
            current_branch = git.current_branch(self.repo_dir)
            self.logger.info("Checking current branch [%s] is equal to specified branch [%s].", current_branch, revision)
            return current_branch == revision

        current_revision = git.head_revision(self.repo_dir)
        self.logger.info("Checking current revision [%s] matches specified revision [%s].", current_revision, revision)
        # Git short SHAs are typically 7-39 hex characters; use prefix matching for those.
        # Full 40-char SHAs and non-hex strings (tags, etc.) use exact comparison.
        full_sha_length = 40
        min_short_sha_length = 7
        if min_short_sha_length <= len(revision) < full_sha_length and all(c in string.hexdigits for c in revision):
            return current_revision.startswith(revision)
        return current_revision == revision
