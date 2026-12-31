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

import copy
import dataclasses
import json
import os
import pickle
import random
import re
import subprocess
import sys
import textwrap
import urllib.error
from unittest import mock

import jsonschema
import pytest

from esrally import config, exceptions, paths
from esrally.track import loader, params, track
from esrally.utils import console, io
from esrally.utils.cases import cases


def strip_ws(s):
    return re.sub(r"\s", "", s)


class StaticClock:
    NOW = 1453362707.0

    @staticmethod
    def now():
        return StaticClock.NOW

    @staticmethod
    def stop_watch():
        return None


class TestSimpleTrackRepository:
    @mock.patch("os.path.exists")
    @mock.patch("os.path.isdir")
    def test_track_from_directory(self, is_dir, path_exists):
        is_dir.return_value = True
        path_exists.return_value = True

        repo = loader.SimpleTrackRepository("/path/to/track/unit-test")
        assert repo.track_name == "unit-test"
        assert repo.track_names == ["unit-test"]
        assert repo.track_dir("unit-test") == "/path/to/track/unit-test"
        assert repo.track_file("unit-test") == "/path/to/track/unit-test/track.json"

    @mock.patch("os.path.exists")
    @mock.patch("os.path.isdir")
    @mock.patch("os.path.isfile")
    def test_track_from_file(self, is_file, is_dir, path_exists):
        is_file.return_value = True
        is_dir.return_value = False
        path_exists.return_value = True

        repo = loader.SimpleTrackRepository("/path/to/track/unit-test/my-track.json")
        assert repo.track_name == "my-track"
        assert repo.track_names == ["my-track"]
        assert repo.track_dir("my-track") == "/path/to/track/unit-test"
        assert repo.track_file("my-track") == "/path/to/track/unit-test/my-track.json"

    @mock.patch("os.path.exists")
    @mock.patch("os.path.isdir")
    @mock.patch("os.path.isfile")
    def test_track_from_named_pipe(self, is_file, is_dir, path_exists):
        is_file.return_value = False
        is_dir.return_value = False
        path_exists.return_value = True

        with pytest.raises(exceptions.SystemSetupError) as exc:
            loader.SimpleTrackRepository("a named pipe cannot point to a track")
        assert exc.value.args[0] == "a named pipe cannot point to a track is neither a file nor a directory"

    @mock.patch("os.path.exists")
    def test_track_from_non_existing_path(self, path_exists):
        path_exists.return_value = False
        with pytest.raises(exceptions.SystemSetupError) as exc:
            loader.SimpleTrackRepository("/path/does/not/exist")
        assert exc.value.args[0] == "Track path /path/does/not/exist does not exist"

    @mock.patch("os.path.isdir")
    @mock.patch("os.path.exists")
    def test_track_from_directory_without_track(self, path_exists, is_dir):
        # directory exists, but not the file
        path_exists.side_effect = [True, False]
        is_dir.return_value = True
        with pytest.raises(exceptions.SystemSetupError) as exc:
            loader.SimpleTrackRepository("/path/to/not/a/track")
        assert exc.value.args[0] == "Could not find track.json in /path/to/not/a/track"

    @mock.patch("os.path.exists")
    @mock.patch("os.path.isdir")
    @mock.patch("os.path.isfile")
    def test_track_from_file_but_not_json(self, is_file, is_dir, path_exists):
        is_file.return_value = True
        is_dir.return_value = False
        path_exists.return_value = True

        with pytest.raises(exceptions.SystemSetupError) as exc:
            loader.SimpleTrackRepository("/path/to/track/unit-test/my-track.xml")
        assert exc.value.args[0] == "/path/to/track/unit-test/my-track.xml has to be a JSON file"


class TestGitRepository:
    class MockGitRepo:
        def __init__(self, remote_url, root_dir, repo_name, resource_name, offline, fetch=True):
            self.repo_dir = f"{root_dir}/{repo_name}"

    @mock.patch("os.path.exists")
    @mock.patch("os.walk")
    def test_track_from_existing_repo(self, walk, exists):
        """
        simulates scanning track repositories with the following structure:
        <root>/
            unittest/
                track.json
            unittest2/
                track.json
            unittest3/
                nested/
                    track.json
                track.json
            src/
                utils.py
        """
        walk.return_value = iter(
            [
                ("/tmp/tracks/default", ["unittest", "unittest2", "unittest3", "src"], []),
                ("/tmp/tracks/default/unittest", [], ["track.json"]),
                ("/tmp/tracks/default/unittest2", [], ["track.json"]),
                ("/tmp/tracks/default/unittest3", ["nested"], ["track.json"]),
                ("/tmp/tracks/default/unittest3/nested", [], ["track.json"]),
                ("/tmp/tracks/src", [], ["utils.py"]),
            ]
        )
        exists.return_value = True
        cfg = config.Config()
        cfg.add(config.Scope.application, "track", "track.name", "unittest")
        cfg.add(config.Scope.application, "track", "repository.name", "default")
        cfg.add(config.Scope.application, "system", "offline.mode", False)
        cfg.add(config.Scope.application, "node", "root.dir", "/tmp")
        cfg.add(config.Scope.application, "benchmarks", "track.repository.dir", "tracks")

        repo = loader.GitTrackRepository(cfg, fetch=False, update=False, repo_class=self.MockGitRepo)

        assert repo.track_name == "unittest"
        assert repo.track_names == ["unittest", "unittest2", "unittest3", "unittest3/nested"]
        assert repo.track_dir("unittest") == "/tmp/tracks/default/unittest"
        assert repo.track_file("unittest") == "/tmp/tracks/default/unittest/track.json"


class TestListTracks:
    @staticmethod
    def a_track(name, *challenges):
        return track.Track(name=name, description=f"description of {name}", challenges=list(challenges))

    @staticmethod
    def default_challenge():
        return track.Challenge(name="default", default=True, auto_generated=True)

    @staticmethod
    def _cfg_with_format(output_format):
        cfg = config.Config()
        cfg.add(config.Scope.application, "system", "list.format", output_format)
        return cfg

    @mock.patch("esrally.track.loader.console.println")
    @mock.patch("esrally.track.loader.tracks")
    def test_lists_tracks_as_text_by_default(self, available_tracks, println):
        available_tracks.return_value = [self.a_track("unittest", self.default_challenge())]

        loader.list_tracks(config.Config())

        printed = [call.args[0] for call in println.call_args_list]
        assert printed[0] == "Available tracks:\n"
        assert "unittest" in printed[1]
        with pytest.raises(json.JSONDecodeError):
            json.loads(printed[1])

    @mock.patch("esrally.track.loader.console.println")
    @mock.patch("esrally.track.loader.tracks")
    def test_lists_tracks_as_json(self, available_tracks, println):
        available_tracks.return_value = [
            self.a_track("zzz", self.default_challenge()),
            self.a_track("aaa", self.default_challenge()),
        ]

        loader.list_tracks(self._cfg_with_format("json"))

        println.assert_called_once()
        assert json.loads(println.call_args.args[0]) == {
            "tracks": [
                {
                    "name": "aaa",
                    "description": "description of aaa",
                    "documents": 0,
                    "compressed-size-in-bytes": 0,
                    "uncompressed-size-in-bytes": 0,
                },
                {
                    "name": "zzz",
                    "description": "description of zzz",
                    "documents": 0,
                    "compressed-size-in-bytes": 0,
                    "uncompressed-size-in-bytes": 0,
                },
            ]
        }

    @mock.patch("esrally.track.loader.console.println")
    @mock.patch("esrally.track.loader.tracks")
    def test_lists_challenges_as_json_when_tracks_define_them(self, available_tracks, println):
        available_tracks.return_value = [
            self.a_track(
                "unittest",
                track.Challenge(name="append-no-conflicts", default=True),
                track.Challenge(name="append-fast-with-conflicts"),
            )
        ]

        loader.list_tracks(self._cfg_with_format("json"))

        listed_track = json.loads(println.call_args.args[0])["tracks"][0]
        assert listed_track["default-challenge"] == "append-no-conflicts"
        assert listed_track["challenges"] == ["append-fast-with-conflicts", "append-no-conflicts"]

    @mock.patch("esrally.track.loader.tracks")
    def test_rejects_unknown_output_format(self, available_tracks):
        available_tracks.return_value = [self.a_track("unittest", self.default_challenge())]

        with pytest.raises(exceptions.RallyAssertionError, match=r"Unknown output format \[yaml\]"):
            loader.list_tracks(self._cfg_with_format("yaml"))


class TestRenderTrack:
    @mock.patch("esrally.track.loader.track_repo")
    @mock.patch("esrally.track.loader.render_template_from_file")
    def test_render_track_to_stdout(self, mock_render, mock_repo, capsys):
        mock_repo.return_value.track_name = "unittest"
        mock_repo.return_value.track_file.return_value = "/path/to/track/unittest/track.json"
        mock_render.return_value = '{"short-description": "test", "indices": [{"name": "test"}]}'

        cfg = config.Config()
        cfg.add(config.Scope.application, "track", "params", {})

        loader.render_track(cfg)

        mock_render.assert_called_once_with(
            "/path/to/track/unittest/track.json",
            {},
            build_flavor=None,
            serverless_operator=False,
        )
        captured = capsys.readouterr()
        assert '"short-description": "test"' in captured.out
        assert '"indices"' in captured.out

    @mock.patch("esrally.track.loader.track_repo")
    @mock.patch("esrally.track.loader.render_template_from_file")
    def test_render_track_to_file(self, mock_render, mock_repo, tmp_path):
        mock_repo.return_value.track_name = "unittest"
        mock_repo.return_value.track_file.return_value = "/path/to/track/unittest/track.json"
        mock_render.return_value = '{"short-description": "test"}'

        cfg = config.Config()
        cfg.add(config.Scope.application, "track", "params", {})

        output_file = tmp_path / "rendered.json"
        loader.render_track(cfg, output_path=str(output_file))

        assert output_file.exists()
        contents = output_file.read_text()
        assert '"short-description": "test"' in contents
        assert contents.endswith("\n")

    @mock.patch("esrally.track.loader.track_repo")
    @mock.patch("esrally.track.loader.render_template_from_file")
    def test_render_track_invalid_json_raises(self, mock_render, mock_repo):
        mock_repo.return_value.track_name = "unittest"
        mock_repo.return_value.track_file.return_value = "/path/to/track/unittest/track.json"
        mock_render.return_value = "not valid json {{"

        cfg = config.Config()
        cfg.add(config.Scope.application, "track", "params", {})

        with pytest.raises(Exception):
            loader.render_track(cfg)


class TestValidateTrack:
    def _track_with_challenges(self, *challenge_specs):
        """
        Build a track from (name, default) pairs. Challenges are not marked selected;
        validation resolves via find_challenge_or_default like race.
        """
        challenges = [track.Challenge(name, default=default, schedule=[]) for name, default in challenge_specs]
        return track.Track(name="unittest", challenges=challenges)

    def _cfg(self, challenge_name=None, track_params=None):
        cfg = config.Config()
        cfg.add(config.Scope.application, "track", "challenge.name", challenge_name)
        cfg.add(config.Scope.application, "track", "params", track_params or {})
        return cfg

    def teardown_method(self, method):
        params._clear_validators()  # pylint: disable=protected-access

    @mock.patch("esrally.track.loader.load_track")
    def test_validate_track_invokes_validators_for_explicit_challenge(self, load_track):
        load_track.return_value = self._track_with_challenges(("validated", True), ("other", False))
        cfg = self._cfg("validated", {"scheduling": [1, 2, 3]})

        received = []

        def validator(track_params):
            received.append(track_params)
            raise exceptions.TrackConfigError("'scheduling' must have 1 or 2 elements but had 3.")

        params.register_validator("validated", validator)
        with pytest.raises(exceptions.TrackConfigError, match="'scheduling' must have 1 or 2 elements but had 3."):
            loader.validate_track(cfg)

        assert received == [{"scheduling": [1, 2, 3]}]
        load_track.assert_called_once_with(cfg, install_dependencies=True)

    @mock.patch("esrally.track.loader.console.println")
    @mock.patch("esrally.track.loader.load_track")
    def test_validate_track_succeeds_when_validators_pass(self, load_track, println):
        load_track.return_value = self._track_with_challenges(("validated", True))
        cfg = self._cfg("validated", {"scheduling": [1]})

        calls = []

        def mark_ok(_):
            calls.append("ok")

        params.register_validator("validated", mark_ok)

        loader.validate_track(cfg)

        assert calls == ["ok"]
        println.assert_called_once_with("Track parameters for challenge [validated] are valid (1 validator ran).")

    @mock.patch("esrally.track.loader.console.println")
    @mock.patch("esrally.track.loader.load_track")
    def test_validate_track_uses_default_challenge_when_challenge_omitted(self, load_track, println):
        load_track.return_value = self._track_with_challenges(("default-challenge", True), ("other", False))
        cfg = self._cfg(None, {"scheduling": [1]})

        calls = []

        def mark_default(_):
            calls.append("default")

        def mark_other(_):
            calls.append("other")

        params.register_validator("default-challenge", mark_default)
        params.register_validator("other", mark_other)

        loader.validate_track(cfg)

        assert calls == ["default"]
        println.assert_called_once_with("Track parameters for challenge [default-challenge] are valid (1 validator ran).")

    @mock.patch("esrally.track.loader.console.println")
    @mock.patch("esrally.track.loader.load_track")
    def test_validate_track_reports_when_no_validators_registered(self, load_track, println):
        load_track.return_value = self._track_with_challenges(("validated", True))
        cfg = self._cfg("validated", {})

        loader.validate_track(cfg)

        println.assert_called_once_with(
            "Track [unittest] challenge [validated] loaded successfully; no validators are registered for this challenge."
        )

    @mock.patch("esrally.track.loader.load_track")
    def test_validate_track_fails_on_unknown_challenge(self, load_track):
        load_track.return_value = self._track_with_challenges(("default-challenge", True), ("other", False))
        cfg = self._cfg("typo-challenge", {})

        def noop(_):
            return None

        params.register_validator("default-challenge", noop)

        with pytest.raises(exceptions.InvalidName, match="Unknown challenge \\[typo-challenge\\] for track \\[unittest\\]"):
            loader.validate_track(cfg)

    @mock.patch("esrally.track.loader.load_track")
    def test_validate_track_fails_when_track_has_no_challenges(self, load_track):
        load_track.return_value = track.Track(name="unittest", challenges=[])
        cfg = self._cfg(None, {})

        with pytest.raises(exceptions.SystemSetupError, match="Track \\[unittest\\] does not provide challenge"):
            loader.validate_track(cfg)

    @mock.patch("esrally.track.loader.load_track")
    def test_validate_track_wraps_unexpected_validator_errors(self, load_track):
        load_track.return_value = self._track_with_challenges(("validated", True))
        cfg = self._cfg("validated", {})

        def boom(_):
            raise ValueError("boom")

        params.register_validator("validated", boom)
        with pytest.raises(exceptions.TrackConfigError, match="Validator \\[boom\\] for challenge \\[validated\\] failed: boom"):
            loader.validate_track(cfg)

    def test_resolve_challenge_and_invoke_validators_matches_race_semantics(self):
        t = self._track_with_challenges(("default-challenge", True), ("other", False))
        cfg = self._cfg(None, {"x": 1})

        received = []
        params.register_validator("default-challenge", received.append)

        challenge = loader.resolve_challenge_and_invoke_validators(t, cfg)

        assert challenge.name == "default-challenge"
        assert received == [{"x": 1}]

    @mock.patch("esrally.track.loader.console.println")
    @mock.patch("esrally.track.loader.load_track")
    def test_track_info_does_not_invoke_validators(self, load_track, println):
        load_track.return_value = self._track_with_challenges(("validated", True))
        # Mark selected so info prints a single challenge schedule without needing full corpora metadata.
        load_track.return_value.challenges[0].selected = True
        cfg = self._cfg("validated", {"scheduling": [1, 2, 3]})

        called = []

        def mark(_):
            called.append(True)

        params.register_validator("validated", mark)

        loader.track_info(cfg)

        assert called == []
        load_track.assert_called_once_with(cfg)

    def test_validate_track_loads_plugin_validators_from_track_path(self):
        track_path = os.path.join(os.path.dirname(__file__), "..", "..", "it", "resources", "track_with_validator")
        cfg = config.Config()
        cfg.add(config.Scope.application, "node", "rally.root", paths.rally_root())
        cfg.add(config.Scope.application, "track", "track.path", os.path.abspath(track_path))
        cfg.add(config.Scope.application, "track", "challenge.name", "validated")
        cfg.add(config.Scope.application, "track", "params", {"ok": 1})
        cfg.add(config.Scope.application, "track", "params.ignore_unused", False)

        loader.validate_track(cfg)

        cfg.add(config.Scope.application, "track", "params", {"ok": 0})
        with pytest.raises(exceptions.TrackConfigError, match="Track parameter 'ok' must be set to 1."):
            loader.validate_track(cfg)


class TestTrackInfo:
    @staticmethod
    def _track():
        schedule = [
            track.Task("create-my-index", track.Operation("create-index", "create-index", params={"include-in-reporting": False})),
            track.Parallel(
                [
                    track.Task("index-append", track.Operation("bulk-op", "bulk"), clients=8),
                    track.Task("query", track.Operation("match-all", "search"), clients=2),
                ]
            ),
        ]
        challenge = track.Challenge("append", description="Append only", default=True, selected=True, schedule=schedule)
        other = track.Challenge("other", schedule=[])
        return track.Track(name="unittest", description="Unit test track", challenges=[challenge, other])

    @mock.patch("esrally.track.loader.console.println")
    @mock.patch("esrally.track.loader.load_track")
    def test_text_output_includes_operation_details(self, load_track, println):
        load_track.return_value = self._track()

        loader.track_info(config.Config())

        lines = [c.args[0] for c in println.call_args_list]
        assert "1. create-my-index [operation: create-index, type: create-index, reporting: false]" in lines
        assert "2. 2 parallel tasks (10 clients):" in lines
        assert "\t2.1 index-append (8 clients) [operation: bulk-op, type: bulk, reporting: true]" in lines
        assert "\t2.2 query (2 clients) [operation: match-all, type: search, reporting: true]" in lines

    @mock.patch("esrally.track.loader.console.println")
    @mock.patch("esrally.track.loader.load_track")
    def test_json_output(self, load_track, println, capsys):
        load_track.return_value = self._track()

        loader.track_info(config.Config(), output_format="json")

        # the JSON document is the only thing written, and it goes straight to stdout
        println.assert_not_called()
        assert json.loads(capsys.readouterr().out) == {
            "track": {
                "name": "unittest",
                "description": "Unit test track",
                "documents": 0,
                "compressed-size-in-bytes": 0,
                "uncompressed-size-in-bytes": 0,
                "challenges": [
                    {
                        "name": "append",
                        "description": "Append only",
                        "default": True,
                        "schedule": [
                            {
                                "name": "create-my-index",
                                "operation": {"name": "create-index", "type": "create-index", "include-in-reporting": False},
                                "clients": 1,
                            },
                            {
                                "parallel": {
                                    "clients": 10,
                                    "tasks": [
                                        {
                                            "name": "index-append",
                                            "operation": {"name": "bulk-op", "type": "bulk", "include-in-reporting": True},
                                            "clients": 8,
                                        },
                                        {
                                            "name": "query",
                                            "operation": {"name": "match-all", "type": "search", "include-in-reporting": True},
                                            "clients": 2,
                                        },
                                    ],
                                }
                            },
                        ],
                    }
                ],
            }
        }

    @mock.patch("esrally.track.loader.load_track")
    def test_json_output_lists_all_challenges_when_none_selected(self, load_track, capsys):
        t = self._track()
        t.challenges[0].selected = False
        load_track.return_value = t

        loader.track_info(config.Config(), output_format="json")

        result = json.loads(capsys.readouterr().out)
        assert [c["name"] for c in result["track"]["challenges"]] == ["append", "other"]

    @mock.patch("esrally.track.loader.load_track")
    def test_unknown_output_format(self, load_track):
        with pytest.raises(exceptions.RallyAssertionError, match=r"Unknown output format \[xml\]"):
            loader.track_info(config.Config(), output_format="xml")
        load_track.assert_not_called()


class TestTrackPreparation:
    @mock.patch("esrally.utils.io.prepare_file_offset_table")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_does_nothing_if_document_file_available(self, is_file, get_size, prepare_file_offset_table):
        is_file.return_value = True
        get_size.return_value = 2000
        prepare_file_offset_table.return_value = 5

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        p.prepare_document_set(
            document_set=track.Documents(
                source_format=track.Documents.SOURCE_FORMAT_BULK,
                document_file="docs.json",
                document_archive="docs.json.bz2",
                number_of_documents=5,
                compressed_size_in_bytes=200,
                uncompressed_size_in_bytes=2000,
            ),
            data_root="/tmp",
        )

        prepare_file_offset_table.assert_called_with("/tmp/docs.json", None)

    @mock.patch("esrally.utils.io.prepare_file_offset_table")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_decompresses_if_archive_available(self, is_file, get_size, prepare_file_offset_table):
        is_file.return_value = True
        get_size.return_value = 2000
        prepare_file_offset_table.return_value = 5

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        p.prepare_document_set(
            document_set=track.Documents(
                source_format=track.Documents.SOURCE_FORMAT_BULK,
                document_file="docs.json",
                document_archive="docs.json.bz2",
                number_of_documents=5,
                compressed_size_in_bytes=200,
                uncompressed_size_in_bytes=2000,
            ),
            data_root="/tmp",
        )

        prepare_file_offset_table.assert_called_with("/tmp/docs.json", None)

    @mock.patch("esrally.utils.io.decompress")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_raise_error_on_wrong_uncompressed_file_size(self, is_file, get_size, decompress):
        # uncompressed file does not exist
        # compressed file exists
        # after decompression, uncompressed file exists
        is_file.side_effect = [False, True, True]
        # compressed file size is 200
        # uncompressed is corrupt, only 1 byte available
        get_size.side_effect = [200, 1]

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.DataError) as exc:
            p.prepare_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_BULK,
                    document_file="docs.json",
                    document_archive="docs.json.bz2",
                    number_of_documents=5,
                    compressed_size_in_bytes=200,
                    uncompressed_size_in_bytes=2000,
                ),
                data_root="/tmp",
            )
        assert exc.value.args[0] == "[/tmp/docs.json] is corrupt. Extracted [1] bytes but [2000] bytes are expected."

        decompress.assert_called_with("/tmp/docs.json.bz2", "/tmp")

    @mock.patch("esrally.utils.io.decompress")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_raise_error_if_compressed_does_not_contain_expected_document_file(self, is_file, get_size, decompress):
        # uncompressed file does not exist
        # compressed file exists
        # after decompression, uncompressed file does not exist (e.g. because the output file name is called differently)
        is_file.side_effect = [False, True, False]
        # compressed file size is 200
        get_size.return_value = 200

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.DataError) as exc:
            p.prepare_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_BULK,
                    base_url="http://benchmarks.elasticsearch.org/corpora/unit-test",
                    document_file="docs.json",
                    document_archive="docs.json.bz2",
                    number_of_documents=5,
                    compressed_size_in_bytes=200,
                    uncompressed_size_in_bytes=2000,
                ),
                data_root="/tmp",
            )
        assert exc.value.args[0] == (
            "Decompressing [/tmp/docs.json.bz2] did not create [/tmp/docs.json]. Please check with the track author if the "
            "compressed archive has been created correctly."
        )

        decompress.assert_called_with("/tmp/docs.json.bz2", "/tmp")

    @mock.patch("esrally.utils.io.prepare_file_offset_table")
    @mock.patch("esrally.utils.io.decompress")
    @mock.patch("esrally.utils.net.download")
    @mock.patch("esrally.utils.io.ensure_dir")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_download_document_archive_if_no_file_available(
        self, is_file, get_size, ensure_dir, download, decompress, prepare_file_offset_table
    ):
        # uncompressed file does not exist
        # compressed file does not exist
        # after download compressed file exists
        # after download uncompressed file still does not exist (in main loop)
        # after download compressed file exists (in main loop)
        # after decompression, uncompressed file exists
        is_file.side_effect = [False, False, True, False, True, True, True]
        # compressed file size is 200 after download
        # compressed file size is 200 after download (in main loop)
        # uncompressed file size is 2000 after decompression
        # uncompressed file size is 2000 after decompression (in main loop)
        get_size.side_effect = [200, 200, 2000, 2000]

        prepare_file_offset_table.return_value = 5

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        p.prepare_document_set(
            document_set=track.Documents(
                source_format=track.Documents.SOURCE_FORMAT_BULK,
                base_url="http://benchmarks.elasticsearch.org/corpora/unit-test",
                document_file="docs.json",
                document_archive="docs.json.bz2",
                number_of_documents=5,
                compressed_size_in_bytes=200,
                uncompressed_size_in_bytes=2000,
            ),
            data_root="/tmp",
        )

        ensure_dir.assert_called_with("/tmp")
        decompress.assert_called_with("/tmp/docs.json.bz2", "/tmp")
        download.assert_called_with(
            "http://benchmarks.elasticsearch.org/corpora/unit-test/docs.json.bz2", "/tmp/docs.json.bz2", 200, progress_indicator=mock.ANY
        )
        prepare_file_offset_table.assert_called_with("/tmp/docs.json", "http://benchmarks.elasticsearch.org/corpora/unit-test")

    @mock.patch("esrally.utils.io.prepare_file_offset_table")
    @mock.patch("esrally.utils.io.decompress")
    @mock.patch("esrally.utils.net.download")
    @mock.patch("esrally.utils.io.ensure_dir")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_download_document_with_trailing_baseurl_slash(
        self, is_file, get_size, ensure_dir, download, decompress, prepare_file_offset_table
    ):
        # uncompressed file does not exist
        # after download uncompressed file exists
        # after download uncompressed file exists (main loop)
        is_file.side_effect = [False, True, True]
        # uncompressed file size is 2000
        get_size.return_value = 2000
        scheme = str(random.choice(["http", "https", "s3", "gs"]))

        prepare_file_offset_table.return_value = 5

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )
        url = f"{scheme}://benchmarks.elasticsearch.org/corpora/unit-test/"
        p.prepare_document_set(
            document_set=track.Documents(
                source_format=track.Documents.SOURCE_FORMAT_BULK,
                base_url=url,
                document_file="docs.json",
                # --> We don't provide a document archive here <--
                document_archive=None,
                number_of_documents=5,
                compressed_size_in_bytes=200,
                uncompressed_size_in_bytes=2000,
            ),
            data_root="/tmp",
        )

        ensure_dir.assert_called_with("/tmp")
        download.assert_called_with(
            f"{scheme}://benchmarks.elasticsearch.org/corpora/unit-test/docs.json", "/tmp/docs.json", 2000, progress_indicator=mock.ANY
        )
        prepare_file_offset_table.assert_called_with("/tmp/docs.json", url)

    @mock.patch("esrally.utils.io.prepare_file_offset_table")
    @mock.patch("esrally.utils.net.download")
    @mock.patch("esrally.utils.io.ensure_dir")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_download_document_file_if_no_file_available(self, is_file, get_size, ensure_dir, download, prepare_file_offset_table):
        # uncompressed file does not exist
        # after download uncompressed file exists
        # after download uncompressed file exists (main loop)
        is_file.side_effect = [False, True, True]
        # uncompressed file size is 2000
        get_size.return_value = 2000

        prepare_file_offset_table.return_value = 5

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        p.prepare_document_set(
            document_set=track.Documents(
                source_format=track.Documents.SOURCE_FORMAT_BULK,
                base_url="http://benchmarks.elasticsearch.org/corpora/unit-test",
                document_file="docs.json",
                # --> We don't provide a document archive here <--
                document_archive=None,
                number_of_documents=5,
                compressed_size_in_bytes=200,
                uncompressed_size_in_bytes=2000,
            ),
            data_root="/tmp",
        )

        ensure_dir.assert_called_with("/tmp")
        download.assert_called_with(
            "http://benchmarks.elasticsearch.org/corpora/unit-test/docs.json", "/tmp/docs.json", 2000, progress_indicator=mock.ANY
        )
        prepare_file_offset_table.assert_called_with("/tmp/docs.json", "http://benchmarks.elasticsearch.org/corpora/unit-test")

    @mock.patch("esrally.utils.net.download")
    @mock.patch("esrally.utils.io.ensure_dir")
    @mock.patch("os.path.isfile")
    def test_raise_download_error_if_offline(self, is_file, ensure_dir, download):
        # uncompressed file does not exist
        is_file.return_value = False

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=True, test_mode=False), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.SystemSetupError) as exc:
            p.prepare_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_BULK,
                    base_url="http://benchmarks.elasticsearch.org/corpora/unit-test",
                    document_file="docs.json",
                    number_of_documents=5,
                    uncompressed_size_in_bytes=2000,
                ),
                data_root="/tmp",
            )

        assert exc.value.args[0] == "Cannot find [/tmp/docs.json]. Please disable offline mode and retry."

        assert ensure_dir.call_count == 0
        assert download.call_count == 0

    @mock.patch("esrally.utils.net.download")
    @mock.patch("esrally.utils.io.ensure_dir")
    @mock.patch("os.path.isfile")
    def test_raise_download_error_if_no_url_provided_and_file_missing(self, is_file, ensure_dir, download):
        # uncompressed file does not exist
        is_file.return_value = False

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.DataError) as exc:
            p.prepare_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_BULK,
                    base_url=None,
                    document_file="docs.json",
                    document_archive=None,
                    number_of_documents=5,
                    uncompressed_size_in_bytes=2000,
                ),
                data_root="/tmp",
            )

        assert exc.value.args[0] == "Cannot download data because no base URL is provided."

        assert ensure_dir.call_count == 0
        assert download.call_count == 0

    @mock.patch("esrally.utils.net.download")
    @mock.patch("esrally.utils.io.ensure_dir")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_raise_download_error_if_no_url_provided_and_wrong_file_size(self, is_file, get_size, ensure_dir, download):
        # uncompressed file exists...
        is_file.return_value = True
        # but it's size is wrong
        get_size.return_value = 100

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.DataError) as exc:
            p.prepare_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_BULK,
                    document_file="docs.json",
                    number_of_documents=5,
                    uncompressed_size_in_bytes=2000,
                ),
                data_root="/tmp",
            )

        assert exc.value.args[0] == (
            "[/tmp/docs.json] is present but does not have the expected size of [2000] bytes and it "
            "cannot be downloaded because no base URL is provided."
        )

        assert ensure_dir.call_count == 0
        assert download.call_count == 0

    @mock.patch("esrally.utils.net.download")
    @mock.patch("esrally.utils.io.ensure_dir")
    @mock.patch("os.path.isfile")
    def test_raise_download_error_no_test_mode_file(self, is_file, ensure_dir, download):
        # uncompressed file does not exist
        is_file.return_value = False

        download.side_effect = urllib.error.HTTPError(
            "http://benchmarks.elasticsearch.org.s3.amazonaws.com/corpora/unit-test/docs-1k.json",
            404,
            "",
            None,  # type: ignore[arg-type]  # TODO remove this ignore when introducing type hints
            None,
        )

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=True), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.DataError) as exc:
            p.prepare_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_BULK,
                    base_url="http://benchmarks.elasticsearch.org/corpora/unit-test",
                    document_file="docs-1k.json",
                    number_of_documents=5,
                    uncompressed_size_in_bytes=None,
                ),
                data_root="/tmp",
            )

        assert exc.value.args[0] == "This track does not support test mode. Ask the track author to add it or disable test mode and retry."

        ensure_dir.assert_called_with("/tmp")
        download.assert_called_with(
            "http://benchmarks.elasticsearch.org/corpora/unit-test/docs-1k.json", "/tmp/docs-1k.json", None, progress_indicator=mock.ANY
        )

    @mock.patch("esrally.utils.net.download")
    @mock.patch("esrally.utils.io.ensure_dir")
    @mock.patch("os.path.isfile")
    def test_raise_download_error_on_connection_problems(self, is_file, ensure_dir, download):
        # uncompressed file does not exist
        is_file.return_value = False

        download.side_effect = urllib.error.HTTPError(
            "http://benchmarks.elasticsearch.org/corpora/unit-test/docs.json",
            500,
            "Internal Server Error",
            None,  # type: ignore[arg-type]  # TODO remove this ignore when introducing type hints
            None,
        )

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.DataError) as exc:
            p.prepare_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_BULK,
                    base_url="http://benchmarks.elasticsearch.org/corpora/unit-test",
                    document_file="docs.json",
                    number_of_documents=5,
                    uncompressed_size_in_bytes=2000,
                ),
                data_root="/tmp",
            )

        assert exc.value.args[0] == (
            "Could not download [http://benchmarks.elasticsearch.org/corpora/unit-test/docs.json] "
            "to [/tmp/docs.json] (HTTP status: 500, reason: Internal Server Error)"
        )

        ensure_dir.assert_called_with("/tmp")
        download.assert_called_with(
            "http://benchmarks.elasticsearch.org/corpora/unit-test/docs.json", "/tmp/docs.json", 2000, progress_indicator=mock.ANY
        )

    @mock.patch("esrally.utils.io.prepare_file_offset_table")
    @mock.patch("esrally.utils.io.decompress")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_prepare_bundled_document_set_if_document_file_available(self, is_file, get_size, decompress, prepare_file_offset_table):
        is_file.return_value = True
        # check only uncompressed
        get_size.side_effect = [2000]
        prepare_file_offset_table.return_value = 5

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        assert p.prepare_bundled_document_set(
            document_set=track.Documents(
                source_format=track.Documents.SOURCE_FORMAT_BULK,
                document_file="docs.json",
                document_archive="docs.json.bz2",
                number_of_documents=5,
                compressed_size_in_bytes=200,
                uncompressed_size_in_bytes=2000,
            ),
            data_root=".",
        )

        prepare_file_offset_table.assert_called_with("./docs.json", None)

    @mock.patch("esrally.utils.io.prepare_file_offset_table")
    @mock.patch("esrally.utils.io.decompress")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_prepare_bundled_document_set_does_nothing_if_no_document_files(self, is_file, get_size, decompress, prepare_file_offset_table):
        # no files present
        is_file.return_value = False

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        assert not p.prepare_bundled_document_set(
            document_set=track.Documents(
                source_format=track.Documents.SOURCE_FORMAT_BULK,
                document_file="docs.json",
                document_archive="docs.json.bz2",
                number_of_documents=5,
                compressed_size_in_bytes=200,
                uncompressed_size_in_bytes=2000,
            ),
            data_root=".",
        )

        assert decompress.call_count == 0
        assert prepare_file_offset_table.call_count == 0

    def test_used_corpora(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {"name": "logs-181998"},
                {"name": "logs-191998"},
                {"name": "logs-201998"},
            ],
            "corpora": [
                {
                    "name": "http_logs_unparsed",
                    "documents": [
                        {
                            "target-index": "logs-181998",
                            "source-file": "documents-181998.unparsed.json.bz2",
                            "document-count": 2708746,
                            "compressed-bytes": 13064317,
                            "uncompressed-bytes": 303920342,
                        },
                        {
                            "target-index": "logs-191998",
                            "source-file": "documents-191998.unparsed.json.bz2",
                            "document-count": 9697882,
                            "compressed-bytes": 47211781,
                            "uncompressed-bytes": 1088378738,
                        },
                        {
                            "target-index": "logs-201998",
                            "source-file": "documents-201998.unparsed.json.bz2",
                            "document-count": 13053463,
                            "compressed-bytes": 63174979,
                            "uncompressed-bytes": 1456836090,
                        },
                    ],
                },
                {
                    "name": "http_logs",
                    "documents": [
                        {
                            "target-index": "logs-181998",
                            "source-file": "documents-181998.json.bz2",
                            "document-count": 2708746,
                            "compressed-bytes": 13815456,
                            "uncompressed-bytes": 363512754,
                        },
                        {
                            "target-index": "logs-191998",
                            "source-file": "documents-191998.json.bz2",
                            "document-count": 9697882,
                            "compressed-bytes": 49439633,
                            "uncompressed-bytes": 1301732149,
                        },
                        {
                            "target-index": "logs-201998",
                            "source-file": "documents-201998.json.bz2",
                            "document-count": 13053463,
                            "compressed-bytes": 65623436,
                            "uncompressed-bytes": 1744012279,
                        },
                    ],
                },
            ],
            "operations": [
                {
                    "name": "bulk-index-1",
                    "operation-type": "bulk",
                    "corpora": ["http_logs"],
                    "indices": ["logs-181998"],
                    "bulk-size": 500,
                },
                {
                    "name": "bulk-index-2",
                    "operation-type": "bulk",
                    "corpora": ["http_logs"],
                    "indices": ["logs-191998"],
                    "bulk-size": 500,
                },
                {
                    "name": "bulk-index-3",
                    "operation-type": "bulk",
                    "corpora": ["http_logs_unparsed"],
                    "indices": ["logs-201998"],
                    "bulk-size": 500,
                },
                {"name": "node-stats", "operation-type": "node-stats"},
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "tasks": [
                                    {
                                        "name": "index-1",
                                        "operation": "bulk-index-1",
                                    },
                                    {
                                        "name": "index-2",
                                        "operation": "bulk-index-2",
                                    },
                                    {
                                        "name": "index-3",
                                        "operation": "bulk-index-3",
                                    },
                                ]
                            }
                        },
                        {"operation": "node-stats"},
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader(selected_challenge="default-challenge")
        full_track = reader("unittest", track_specification, "/mappings")
        used_corpora = sorted(loader.used_corpora(full_track), key=lambda c: c.name)
        assert len(used_corpora) == 2
        assert used_corpora[0].name == "http_logs"
        # each bulk operation requires a different data file but they should have been merged properly.
        assert {d.document_archive for d in used_corpora[0].documents} == {"documents-181998.json.bz2", "documents-191998.json.bz2"}

        assert used_corpora[1].name == "http_logs_unparsed"
        assert {d.document_archive for d in used_corpora[1].documents} == {"documents-201998.unparsed.json.bz2"}

    @mock.patch("esrally.utils.io.prepare_file_offset_table")
    @mock.patch("esrally.utils.io.decompress")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_prepare_bundled_document_set_decompresses_compressed_docs(self, is_file, get_size, decompress, prepare_file_offset_table):
        # uncompressed is missing
        # decompressed is present
        # check if uncompressed is present after decompression
        # final loop iteration - uncompressed is present now
        is_file.side_effect = [False, True, True, True]
        # compressed
        # uncompressed after decompression
        # uncompressed in final loop iteration
        get_size.side_effect = [200, 2000, 2000]
        prepare_file_offset_table.return_value = 5

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        assert p.prepare_bundled_document_set(
            document_set=track.Documents(
                source_format=track.Documents.SOURCE_FORMAT_BULK,
                document_file="docs.json",
                document_archive="docs.json.bz2",
                number_of_documents=5,
                compressed_size_in_bytes=200,
                uncompressed_size_in_bytes=2000,
            ),
            data_root=".",
        )

        prepare_file_offset_table.assert_called_with("./docs.json", None)

    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_prepare_bundled_document_set_error_compressed_docs_wrong_size(self, is_file, get_size):
        # uncompressed is missing
        # decompressed is present
        is_file.side_effect = [False, True]
        # compressed has wrong size
        get_size.side_effect = [150]

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.DataError) as exc:
            p.prepare_bundled_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_BULK,
                    document_file="docs.json",
                    document_archive="docs.json.bz2",
                    number_of_documents=5,
                    compressed_size_in_bytes=200,
                    uncompressed_size_in_bytes=2000,
                ),
                data_root=".",
            )

        assert exc.value.args[0] == "[./docs.json.bz2] is present but does not have the expected size of [200] bytes."

    @mock.patch("esrally.utils.io.prepare_file_offset_table")
    @mock.patch("esrally.utils.io.decompress")
    @mock.patch("os.path.getsize")
    @mock.patch("os.path.isfile")
    def test_prepare_bundled_document_set_uncompressed_docs_wrong_size(self, is_file, get_size, decompress, prepare_file_offset_table):
        # uncompressed is present
        is_file.side_effect = [True]
        # uncompressed
        get_size.side_effect = [1500]

        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=False), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.DataError) as exc:
            p.prepare_bundled_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_BULK,
                    document_file="docs.json",
                    document_archive="docs.json.bz2",
                    number_of_documents=5,
                    compressed_size_in_bytes=200,
                    uncompressed_size_in_bytes=2000,
                ),
                data_root=".",
            )
        assert exc.value.args[0] == "[./docs.json] is present but does not have the expected size of [2000] bytes."

        assert prepare_file_offset_table.call_count == 0


class TestOtlpDocumentPreparation:
    """Tests for the OTLP-specific path in DocumentSetPreparator — specifically the compressed
    .pb download support that mirrors the JSON corpus's archive compression."""

    @pytest.fixture(autouse=True)
    def count_records(self):
        with mock.patch.object(io.OtlpProtobufFile, "count_records", return_value=10) as m:
            yield m

    def _doc_set(self, *, archive=None, compressed_size=0):
        return track.Documents(
            source_format=track.Documents.SOURCE_FORMAT_OTLP_METRICS,
            document_file="metrics.otlp.json",
            document_archive=archive,
            number_of_documents=10,
            base_url="http://example.com/otlp",
            uncompressed_size_in_bytes=2000,
            compressed_size_in_bytes=compressed_size,
        )

    def _preparator(self):
        return loader.DocumentSetPreparator(
            track_name="unit-test",
            downloader=mock.MagicMock(spec=loader.Downloader),
            decompressor=mock.MagicMock(spec=loader.Decompressor),
        )

    def test_skips_when_pb_already_valid(self):
        p = self._preparator()
        with mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=True):
            p.prepare_document_set(self._doc_set(), data_root="/tmp")
        p.downloader.download.assert_not_called()

    def test_skips_record_count_when_offset_index_exists(self, tmp_path, count_records):
        (tmp_path / "metrics.otlp.json.pb.offset").write_text("0;0\n")
        p = self._preparator()
        with mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=True):
            p.prepare_document_set(self._doc_set(), data_root=str(tmp_path))
        count_records.assert_not_called()
        p.downloader.download.assert_not_called()

    def test_refetches_when_local_pb_has_wrong_record_count(self, count_records):
        count_records.side_effect = [9, 10]
        p = self._preparator()
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=True),
            mock.patch.object(io.OtlpProtobufFile, "remove") as remove,
        ):
            p.prepare_document_set(self._doc_set(), data_root="/tmp")

        remove.assert_called_once_with()
        assert p.downloader.download.call_args_list == [
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb"),
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb.offset"),
        ]

    def test_refetches_when_local_pb_is_truncated(self, count_records):
        count_records.side_effect = [exceptions.DataError("Truncated record payload"), 10]
        p = self._preparator()
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=True),
            mock.patch.object(io.OtlpProtobufFile, "remove") as remove,
        ):
            p.prepare_document_set(self._doc_set(), data_root="/tmp")

        remove.assert_called_once_with()
        assert p.downloader.download.call_args_list == [
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb"),
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb.offset"),
        ]

    def test_converts_json_when_fetched_pb_has_wrong_record_count(self, count_records):
        count_records.return_value = 9
        p = self._preparator()
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", side_effect=[False, True]),
            mock.patch.object(io.OtlpProtobufFile, "remove") as remove,
            mock.patch.object(io.OtlpProtobufFile, "create", return_value=10) as create,
            mock.patch.object(p, "is_locally_available", return_value=True),
            mock.patch.object(p, "has_expected_size", return_value=True),
        ):
            p.prepare_document_set(self._doc_set(), data_root="/tmp")

        remove.assert_called_once_with()
        create.assert_called_once_with(signal="metrics")

    def test_tries_compressed_pb_first_when_corpus_is_compressed(self):
        p = self._preparator()
        # is_valid: False before download, True after decompress
        with mock.patch.object(io.OtlpProtobufFile, "is_valid", side_effect=[False, True]), mock.patch("os.remove"):
            p.prepare_document_set(
                self._doc_set(archive="metrics.otlp.json.zst", compressed_size=500),
                data_root="/tmp",
            )

        # downloaded the .pb.zst and the offset index from the base URL
        assert p.downloader.download.call_args_list == [
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb.zst"),
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb.offset"),
        ]
        # decompressed it into the .pb path
        p.decompressor.decompress.assert_called_once_with(
            "/tmp/metrics.otlp.json.pb.zst", "/tmp/metrics.otlp.json.pb", uncompressed_size=None
        )

    def test_falls_back_to_uncompressed_pb_when_compressed_unavailable(self):
        p = self._preparator()
        # compressed .pb is missing, uncompressed .pb and its offset index succeed
        p.downloader.download.side_effect = [exceptions.DataError("not found"), None, None]
        with mock.patch.object(io.OtlpProtobufFile, "is_valid", side_effect=[False, True]):
            p.prepare_document_set(
                self._doc_set(archive="metrics.otlp.json.zst", compressed_size=500),
                data_root="/tmp",
            )

        assert p.downloader.download.call_args_list[1:] == [
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb"),
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb.offset"),
        ]
        # never decompressed
        p.decompressor.decompress.assert_not_called()

    def test_skips_compressed_attempt_when_corpus_is_uncompressed(self):
        p = self._preparator()
        with mock.patch.object(io.OtlpProtobufFile, "is_valid", side_effect=[False, True]):
            p.prepare_document_set(self._doc_set(), data_root="/tmp")

        # no archive attempt — only the uncompressed .pb and its offset index
        assert p.downloader.download.call_args_list == [
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb"),
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb.offset"),
        ]
        p.decompressor.decompress.assert_not_called()

    def test_downloads_pbgz_offset_when_gzip_records(self):
        p = self._preparator()
        with mock.patch.object(io.OtlpProtobufFile, "is_valid", side_effect=[False, True]):
            p.prepare_document_set(self._doc_set(), data_root="/tmp", fmt=loader.OtlpMetricsDocumentSetFormat(gzip_records=True))

        assert p.downloader.download.call_args_list == [
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pbgz"),
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pbgz.offset"),
        ]

    def test_offset_download_failure_is_non_fatal_and_removes_stale_index(self, tmp_path):
        stale_offset = tmp_path / "metrics.otlp.json.pb.offset"
        stale_offset.write_text("0;0\n")
        p = self._preparator()
        p.downloader.download.side_effect = [None, exceptions.DataError("not found")]
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", side_effect=[False, True]),
            mock.patch.object(io.OtlpProtobufFile, "create") as create,
        ):
            p.prepare_document_set(self._doc_set(), data_root=str(tmp_path))

        assert not stale_offset.exists()
        create.assert_not_called()

    def test_offset_download_failure_without_existing_index(self, tmp_path):
        p = self._preparator()
        p.downloader.download.side_effect = [None, exceptions.SystemSetupError("not found")]
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", side_effect=[False, True]),
            mock.patch.object(io.OtlpProtobufFile, "create") as create,
        ):
            p.prepare_document_set(self._doc_set(), data_root=str(tmp_path))

        assert p.downloader.download.call_count == 2
        create.assert_not_called()

    @mock.patch("esrally.utils.net.download")
    def test_raise_download_error_no_test_mode_file(self, download, tmp_path):
        download.side_effect = urllib.error.HTTPError(
            "http://example.com/otlp",
            404,
            "",
            None,  # type: ignore[arg-type]  # TODO remove this ignore when introducing type hints
            None,
        )
        p = loader.DocumentSetPreparator(
            track_name="unit-test", downloader=loader.Downloader(offline=False, test_mode=True), decompressor=loader.Decompressor()
        )

        with pytest.raises(exceptions.DataError) as exc:
            p.prepare_document_set(
                document_set=track.Documents(
                    source_format=track.Documents.SOURCE_FORMAT_OTLP_METRICS,
                    base_url="http://example.com/otlp",
                    document_file="metrics.otlp-1k.json",
                    document_archive="metrics.otlp-1k.json.zst",
                    number_of_documents=1000,
                    compressed_size_in_bytes=None,
                    uncompressed_size_in_bytes=None,
                ),
                data_root=str(tmp_path),
            )

        assert exc.value.args[0] == "This track does not support test mode. Ask the track author to add it or disable test mode and retry."
        # missing pre-built .pb files fall through to the source archive
        assert [c.args[:2] for c in download.call_args_list] == [
            ("http://example.com/otlp/metrics.otlp-1k.json.pb.zst", str(tmp_path / "metrics.otlp-1k.json.pb.zst")),
            ("http://example.com/otlp/metrics.otlp-1k.json.pb", str(tmp_path / "metrics.otlp-1k.json.pb")),
            ("http://example.com/otlp/metrics.otlp-1k.json.zst", str(tmp_path / "metrics.otlp-1k.json.zst")),
        ]

    def test_converts_local_json_when_pb_unavailable(self, count_records):
        p = self._preparator()
        p.downloader.download.side_effect = exceptions.DataError("not found")
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=False),
            mock.patch.object(io.OtlpProtobufFile, "create", return_value=10) as create,
            mock.patch.object(p, "is_locally_available", return_value=True),
            mock.patch.object(p, "has_expected_size", return_value=True),
        ):
            p.prepare_document_set(self._doc_set(), data_root="/tmp")

        # only the .pb was attempted — no offset index and no JSON download
        p.downloader.download.assert_called_once_with("http://example.com/otlp", "/tmp/metrics.otlp.json.pb")
        create.assert_called_once_with(signal="metrics")
        # builds the offset index
        count_records.assert_called_once_with()

    def test_converts_local_json_when_offline(self):
        p = loader.DocumentSetPreparator(
            track_name="unit-test",
            downloader=loader.Downloader(offline=True, test_mode=False),
            decompressor=mock.MagicMock(spec=loader.Decompressor),
        )
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=False),
            mock.patch.object(io.OtlpProtobufFile, "create", return_value=10) as create,
            mock.patch.object(p, "is_locally_available", return_value=True),
            mock.patch.object(p, "has_expected_size", return_value=True),
        ):
            p.prepare_document_set(self._doc_set(archive="metrics.otlp.json.zst", compressed_size=500), data_root="/tmp")

        create.assert_called_once_with(signal="metrics")

    def test_downloads_and_converts_json_when_pb_unavailable(self):
        p = self._preparator()
        p.downloader.download.side_effect = [exceptions.DataError("not found"), None]
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=False),
            mock.patch.object(io.OtlpProtobufFile, "create", return_value=10) as create,
            mock.patch.object(p, "is_locally_available", side_effect=[False, True]),
            mock.patch.object(p, "has_expected_size", return_value=True),
        ):
            p.prepare_document_set(self._doc_set(), data_root="/tmp")

        assert p.downloader.download.call_args_list == [
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json.pb"),
            mock.call("http://example.com/otlp", "/tmp/metrics.otlp.json", 2000),
        ]
        create.assert_called_once_with(signal="metrics")

    def test_raises_and_removes_pb_when_record_count_mismatches(self):
        p = self._preparator()
        p.downloader.download.side_effect = exceptions.DataError("not found")
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=False),
            mock.patch.object(io.OtlpProtobufFile, "create", return_value=9),
            mock.patch.object(io.OtlpProtobufFile, "remove") as remove,
            mock.patch.object(p, "is_locally_available", return_value=True),
            mock.patch.object(p, "has_expected_size", return_value=True),
        ):
            with pytest.raises(exceptions.DataError) as exc:
                p.prepare_document_set(self._doc_set(), data_root="/tmp")

        assert exc.value.message == (
            "Data in [/tmp/metrics.otlp.json] for track [unit-test] are invalid. Expected [10] records but got [9]."
        )
        remove.assert_called_once_with()

    def test_bundled_converts_local_json(self):
        p = self._preparator()
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=False),
            mock.patch.object(io.OtlpProtobufFile, "create", return_value=10) as create,
            mock.patch.object(p, "is_locally_available", return_value=True),
            mock.patch.object(p, "has_expected_size", return_value=True),
        ):
            assert p.prepare_bundled_document_set(self._doc_set(), data_root="/tmp")

        create.assert_called_once_with(signal="metrics")

    def test_bundled_raises_and_removes_pb_when_record_count_mismatches(self):
        p = self._preparator()
        with (
            mock.patch.object(io.OtlpProtobufFile, "is_valid", return_value=False),
            mock.patch.object(io.OtlpProtobufFile, "create", return_value=11),
            mock.patch.object(io.OtlpProtobufFile, "remove") as remove,
            # source missing, archive present, source present after decompression
            mock.patch.object(p, "is_locally_available", side_effect=[False, True, True]),
            mock.patch.object(p, "has_expected_size", return_value=True),
        ):
            with pytest.raises(exceptions.DataError) as exc:
                p.prepare_bundled_document_set(
                    self._doc_set(archive="metrics.otlp.json.zst", compressed_size=500),
                    data_root="/tmp",
                )

        assert exc.value.message == (
            "Data in [/tmp/metrics.otlp.json] for track [unit-test] are invalid. Expected [10] records but got [11]."
        )
        p.decompressor.decompress.assert_called_once_with("/tmp/metrics.otlp.json.zst", "/tmp/metrics.otlp.json", 2000)
        remove.assert_called_once_with()


class TestDocumentSetFormats:
    def test_registry_covers_all_source_formats(self):
        assert loader.DOCUMENT_SET_FORMATS == {
            track.Documents.SOURCE_FORMAT_BULK: loader.BulkDocumentSetFormat,
            track.Documents.SOURCE_FORMAT_OTLP_METRICS: loader.OtlpMetricsDocumentSetFormat,
        }

    def test_otlp_formats_map_to_signals(self):
        otlp_formats = {f for f in loader.DOCUMENT_SET_FORMATS.values() if issubclass(f, loader.OtlpDocumentSetFormat)}
        assert {f.source_format for f in otlp_formats} == set(track.Documents.OTLP_SIGNALS)

    @mock.patch("esrally.track.loader._otlp_gzip_preferences_for_corpus")
    def test_otlp_variants_per_gzip_preference(self, gzip_prefs):
        corpus = track.DocumentCorpus("otlp")
        gzip_prefs.return_value = {True, False}
        variants = loader.OtlpMetricsDocumentSetFormat.variants(mock.Mock(), corpus)
        assert [(type(v), v.gzip_records) for v in variants] == [
            (loader.OtlpMetricsDocumentSetFormat, False),
            (loader.OtlpMetricsDocumentSetFormat, True),
        ]

        gzip_prefs.return_value = set()
        variants = loader.OtlpMetricsDocumentSetFormat.variants(mock.Mock(), corpus)
        assert [v.gzip_records for v in variants] == [False]

    def test_bulk_has_single_variant(self):
        variants = loader.BulkDocumentSetFormat.variants(mock.Mock(), track.DocumentCorpus("bulk"))
        assert len(variants) == 1
        assert isinstance(variants[0], loader.BulkDocumentSetFormat)

    def test_formats_are_picklable(self):
        restored = pickle.loads(pickle.dumps(loader.OtlpMetricsDocumentSetFormat(gzip_records=True)))
        assert isinstance(restored, loader.OtlpMetricsDocumentSetFormat)
        assert restored.gzip_records is True
        assert isinstance(pickle.loads(pickle.dumps(loader.BulkDocumentSetFormat())), loader.BulkDocumentSetFormat)

    @mock.patch("esrally.track.loader._otlp_gzip_preferences_for_corpus", return_value={True})
    @mock.patch("esrally.track.loader.used_corpora")
    def test_default_preparator_yields_one_task_per_document_set(self, used_corpora, gzip_prefs):
        bulk_docs = track.Documents(source_format=track.Documents.SOURCE_FORMAT_BULK, document_file="docs.json")
        otlp_docs = track.Documents(source_format=track.Documents.SOURCE_FORMAT_OTLP_METRICS, document_file="metrics.otlp.json")
        used_corpora.return_value = [track.DocumentCorpus("c", documents=[bulk_docs, otlp_docs])]

        tasks = list(loader.DefaultTrackPreparator().on_prepare_track(track.Track(name="t"), "/data"))

        assert [func for func, _ in tasks] == [loader.prepare_document, loader.prepare_document]
        assert [params["document_set"] for _, params in tasks] == [bulk_docs, otlp_docs]
        bulk_formats, otlp_formats = (params["formats"] for _, params in tasks)
        assert [type(f) for f in bulk_formats] == [loader.BulkDocumentSetFormat]
        assert [(type(f), f.gzip_records) for f in otlp_formats] == [(loader.OtlpMetricsDocumentSetFormat, True)]

    @mock.patch("esrally.track.loader.data_dir", return_value=["/track", "/corpus"])
    def test_prepare_document_falls_back_to_corpus_dir_for_all_formats(self, data_dir):
        preparator = mock.create_autospec(loader.DocumentSetPreparator, instance=True)
        preparator.prepare_bundled_document_set.return_value = False
        docs = track.Documents(source_format=track.Documents.SOURCE_FORMAT_OTLP_METRICS, document_file="metrics.otlp.json")
        pb = loader.OtlpMetricsDocumentSetFormat(gzip_records=False)
        pbgz = loader.OtlpMetricsDocumentSetFormat(gzip_records=True)

        loader.prepare_document(mock.Mock(), track.Track(name="t"), track.DocumentCorpus("c"), preparator, docs, [pb, pbgz])

        assert preparator.prepare_bundled_document_set.call_args_list == [
            mock.call(docs, "/track", pb),
            mock.call(docs, "/track", pbgz),
        ]
        assert preparator.prepare_document_set.call_args_list == [
            mock.call(docs, "/corpus", pb),
            mock.call(docs, "/corpus", pbgz),
        ]

    @mock.patch("esrally.track.loader.data_dir", return_value=["/track", "/corpus"])
    def test_prepare_document_rejects_formats_split_across_dirs(self, data_dir):
        preparator = mock.create_autospec(loader.DocumentSetPreparator, instance=True)
        preparator.prepare_bundled_document_set.side_effect = [True, False]
        docs = track.Documents(source_format=track.Documents.SOURCE_FORMAT_OTLP_METRICS, document_file="metrics.otlp.json")
        pb = loader.OtlpMetricsDocumentSetFormat(gzip_records=False)
        pbgz = loader.OtlpMetricsDocumentSetFormat(gzip_records=True)

        with pytest.raises(exceptions.DataError) as exc:
            loader.prepare_document(mock.Mock(), track.Track(name="t"), track.DocumentCorpus("c"), preparator, docs, [pb, pbgz])

        assert exc.value.message == (
            "Document set [metrics.otlp.json] in track [t] is only partially prepared in [/track]. "
            "Add the source file to [/track] or remove the prepared files from it."
        )
        preparator.prepare_document_set.assert_not_called()


class TestTrackSchemaSourceFormat:
    @pytest.fixture(scope="class")
    def schema(self):
        with open(os.path.join(paths.rally_root(), "resources", "track-schema.json"), encoding="utf-8") as f:
            return json.load(f)

    @staticmethod
    def _track_spec(corpus_source_format=None, document_source_format=None):
        corpus = {"name": "c", "documents": [{"source-file": "docs.json", "document-count": 1}]}
        if corpus_source_format:
            corpus["source-format"] = corpus_source_format
        if document_source_format:
            corpus["documents"][0]["source-format"] = document_source_format
        return {"corpora": [corpus]}

    def test_enum_matches_registered_formats(self, schema):
        corpus_props = schema["properties"]["corpora"]["items"]["properties"]
        document_props = corpus_props["documents"]["items"]["properties"]
        assert set(corpus_props["source-format"]["enum"]) == set(loader.DOCUMENT_SET_FORMATS)
        assert set(document_props["source-format"]["enum"]) == set(loader.DOCUMENT_SET_FORMATS)

    @pytest.mark.parametrize("source_format", [track.Documents.SOURCE_FORMAT_BULK, track.Documents.SOURCE_FORMAT_OTLP_METRICS])
    def test_accepts_supported_source_format(self, schema, source_format):
        jsonschema.validate(self._track_spec(corpus_source_format=source_format), schema)
        jsonschema.validate(self._track_spec(document_source_format=source_format), schema)

    @pytest.mark.parametrize("on_corpus", [True, False])
    def test_rejects_unsupported_source_format(self, schema, on_corpus):
        spec = (
            self._track_spec(corpus_source_format="otlp-unknown") if on_corpus else self._track_spec(document_source_format="otlp-unknown")
        )
        with pytest.raises(jsonschema.exceptions.ValidationError, match="'otlp-unknown' is not one of"):
            jsonschema.validate(spec, schema)


class TestTemplateSource:
    @mock.patch("esrally.utils.io.dirname")
    @mock.patch.object(loader.TemplateSource, "read_glob_files")
    def test_entrypoint_of_replace_includes(self, patched_read_glob, patched_dirname):
        track = textwrap.dedent("""
        {% import "rally.helpers" as rally with context %}
        {
          "version": 2,
          "description": "unittest track",
          "data-url": "http://benchmarks.elasticsearch.org.s3.amazonaws.com/corpora/geonames",
          "indices": [
            {
              "name": "geonames",
              "body": "index.json"
            }
          ],
          "corpora": [
            {
              "name": "geonames",
              "base-url": "http://benchmarks.elasticsearch.org.s3.amazonaws.com/corpora/geonames",
              "documents": [
                {
                  "source-file": "documents-2.json.bz2",
                  "document-count": 11396505,
                  "compressed-bytes": 264698741,
                  "uncompressed-bytes": 3547614383
                }
              ]
            }
          ],
          "operations": [
            {{ rally.collect(parts="operations/*.json") }}
          ],
          "challenges": [
            {{ rally.collect(parts="challenges/*.json") }}
          ]
        }
        """)

        def dummy_read_glob(c):
            return f'{{"replaced {c}": "true"}}'

        patched_read_glob.side_effect = dummy_read_glob

        base_path = "~/.rally/benchmarks/tracks/default/geonames"
        template_file_name = "track.json"
        tmpl_src = loader.TemplateSource(base_path, template_file_name)
        expected_response = textwrap.dedent("""
            {% import "rally.helpers" as rally with context %}
            {
              "version": 2,
              "description": "unittest track",
              "data-url": "http://benchmarks.elasticsearch.org.s3.amazonaws.com/corpora/geonames",
              "indices": [
                {
                  "name": "geonames",
                  "body": "index.json"
                }
              ],
              "corpora": [
                {
                  "name": "geonames",
                  "base-url": "http://benchmarks.elasticsearch.org.s3.amazonaws.com/corpora/geonames",
                  "documents": [
                    {
                      "source-file": "documents-2.json.bz2",
                      "document-count": 11396505,
                      "compressed-bytes": 264698741,
                      "uncompressed-bytes": 3547614383
                    }
                  ]
                }
              ],
              "operations": [
                {"replaced ~/.rally/benchmarks/tracks/default/geonames/operations/*.json": "true"}
              ],
              "challenges": [
                {"replaced ~/.rally/benchmarks/tracks/default/geonames/challenges/*.json": "true"}
              ]
            }
            """)

        assert tmpl_src.replace_includes(base_path, track) == expected_response

    def test_read_glob_files(self):
        tmpl_obj = loader.TemplateSource(
            base_path="/some/path/to/a/rally/track",
            template_file_name="track.json",
            fileglobber=lambda pat: [
                os.path.join(os.path.dirname(__file__), "resources", "track_fragment_1.json"),
                os.path.join(os.path.dirname(__file__), "resources", "track_fragment_2.json"),
            ],
        )
        response = tmpl_obj.read_glob_files("*track_fragment_*.json")
        expected_response = '{\n  "item1": "value1"\n}\n,\n{\n  "item2": "value2"\n}\n'

        assert response == expected_response


def assert_equal_ignore_whitespace(expected, actual):
    assert strip_ws(expected) == strip_ws(actual)


class TestTemplateRender:
    unittest_template_internal_vars = loader.default_internal_template_vars(
        clock=StaticClock, build_flavor="test", serverless_operator=False
    )

    def test_render_simple_template(self):
        template = """
        {
            "key": {{'01-01-2000' | days_ago(now)}},
            "key2": "static value",
            "key3": "{{build_flavor}}",
            "key4": {{serverless_operator}},
            "key5": {{now | get_start_date('%Y-%m-%d') | tojson}},
            "key6": {{now | get_end_date(1, '%Y-%m-%d') | tojson}}
        }
        """

        rendered = loader.render_template(template, template_internal_vars=self.unittest_template_internal_vars)

        expected = """
        {
            "key": 5864,
            "key2": "static value",
            "key3": "test",
            "key4": False,
            "key5": "2016-01-21",
            "key6": "2016-01-22"
        }
        """
        assert rendered == expected

    def test_render_template_with_external_variables(self):
        template = """
        {
            "greeting": "{{greeting | default("Aloha")}}",
            "name": "{{name | default("stranger")}}"
        }
        """

        rendered = loader.render_template(
            template, template_vars={"greeting": "Hi"}, template_internal_vars=self.unittest_template_internal_vars
        )

        expected = """
        {
            "greeting": "Hi",
            "name": "stranger"
        }
        """
        assert rendered == expected

    def test_render_template_with_globbing(self):
        def key_globber(e):
            if e == "dynamic-key-*":
                return [
                    "dynamic-key-1",
                    "dynamic-key-2",
                    "dynamic-key-3",
                ]
            else:
                return []

        template = """
        {% import "rally.helpers" as rally %}
        {
            "key1": "static value",
            {{ rally.collect(parts="dynamic-key-*") }}

        }
        """

        source = io.DictStringFileSourceFactory(
            {
                "dynamic-key-1": [textwrap.dedent('"dkey1": "value1"')],
                "dynamic-key-2": [textwrap.dedent('"dkey2": "value2"')],
                "dynamic-key-3": [textwrap.dedent('"dkey3": "value3"')],
            }
        )

        template_source = loader.TemplateSource("", "track.json", source=source, fileglobber=key_globber)
        template_source.load_template_from_string(template)

        rendered = loader.render_template(template_source.assembled_source, template_internal_vars=self.unittest_template_internal_vars)

        expected = """
        {
            "key1": "static value",
            "dkey1": "value1",
            "dkey2": "value2",
            "dkey3": "value3"

        }
        """
        assert_equal_ignore_whitespace(expected, rendered)

    def test_render_template_with_variables(self):
        template = """
        {% set _clients = clients if clients is defined else 16 %}
        {% set _bulk_size = bulk_size if bulk_size is defined else 100 %}
        {% import "rally.helpers" as rally with context %}
        {
            "key1": "static value",
            "dkey1": {{ _clients }},
            "dkey2": {{ _bulk_size }}
        }
        """
        rendered = loader.render_template(
            template, template_vars={"clients": 8}, template_internal_vars=self.unittest_template_internal_vars
        )

        expected = """
        {
            "key1": "static value",
            "dkey1": 8,
            "dkey2": 100
        }
        """
        assert_equal_ignore_whitespace(expected, rendered)

    def test_render_template_with_conditions(self):
        template = """
        {
            {%- if build_flavor != "test" %}
            "key1": "build_flavor"
            {%- elif serverless_operator %}
            "key1": "serverless_operator"
            {%- elif lifecycle == "ilm" %}
            "key1": "ilm"
            {%- else %}
            "key1": "else"
            {%- endif %}
        }
        """
        rendered = loader.render_template(
            template, template_vars={"lifecycle": "ilm"}, template_internal_vars=self.unittest_template_internal_vars
        )

        expected = """
        {
            "key1": "ilm"
        }
        """
        assert_equal_ignore_whitespace(expected, rendered)


class TestCompleteTrackParams:
    assembled_source = textwrap.dedent("""{% import "rally.helpers" as rally with context %}
        "key1": "value1",
        "key2": {{ value2 | default(3) }},
        "key3": {{ value3 | default("default_value3") }}
        "key4": {{ value2 | default(3) }}
        "key5": {{ build_flavor }}
    """)

    def test_check_complete_track_params_contains_all_track_params(self):
        complete_track_params = loader.CompleteTrackParams()
        loader.register_all_params_in_track(self.assembled_source, complete_track_params)

        assert complete_track_params.sorted_track_defined_params == ["value2", "value3"]

    def test_check_complete_track_params_does_not_fail_with_no_track_params(self):
        complete_track_params = loader.CompleteTrackParams()
        loader.register_all_params_in_track("{}", complete_track_params)

        assert complete_track_params.sorted_track_defined_params == []

    def test_internal_user_defined_track_params(self):
        # track params that deliberatly collide with internal variables
        track_params = {"now": "test", "build_flavor": "test"}
        complete_track_params = loader.CompleteTrackParams(user_specified_track_params=track_params)

        assert sorted(complete_track_params.internal_user_defined_track_params()) == ["build_flavor", "now"]

    def test_unused_user_defined_track_params(self):
        track_params = {"number_of_repliacs": 1, "enable_source": True, "number_of_shards": 5}  # deliberate typo  # unknown parameter

        complete_track_params = loader.CompleteTrackParams(user_specified_track_params=track_params)
        complete_track_params.populate_track_defined_params(
            list_of_track_params=[
                "bulk_indexing_clients",
                "bulk_indexing_iterations",
                "bulk_size",
                "cluster_health",
                "number_of_replicas",
                "number_of_shards",
            ]
        )

        assert sorted(complete_track_params.unused_user_defined_track_params()) == ["enable_source", "number_of_repliacs"]

    def test_unused_user_defined_track_params_doesnt_fail_with_detaults(self):
        complete_track_params = loader.CompleteTrackParams()
        complete_track_params.populate_track_defined_params(
            list_of_track_params=[
                "bulk_indexing_clients",
                "bulk_indexing_iterations",
                "bulk_size",
                "cluster_health",
                "number_of_replicas",
                "number_of_shards",
            ]
        )

        assert sorted(complete_track_params.unused_user_defined_track_params()) == []


class TestTrackPostProcessing:
    track_with_params_as_string = textwrap.dedent("""{
        "indices": [
            {
                "name": "test-index",
                "body": "test-index-body.json",
            }
        ],
        "corpora": [
            {
                "name": "unittest",
                "documents": [
                    {
                        "source-file": "documents.json.bz2",
                        "document-count": 10,
                        "compressed-bytes": 100,
                        "uncompressed-bytes": 10000
                    }
                ]
            }
        ],
        "operations": [
            {
                "name": "index-append",
                "operation-type": "bulk",
                "bulk-size": 5000
            },
            {
                "name": "search",
                "operation-type": "search"
            }
        ],
        "challenges": [
            {
                "name": "default-challenge",
                "description": "Default challenge",
                "schedule": [
                    {
                        "clients": {{ bulk_indexing_clients | default(8) }},
                        "operation": "index-append",
                        "warmup-time-period": 100,
                        "time-period": 240
                    },
                    {
                        "parallel": {
                            "tasks": [
                                {
                                    "name": "search #1",
                                    "clients": 4,
                                    "operation": "search",
                                    "warmup-iterations": 1000,
                                    "iterations": 2000,
                                    "target-interval": 30
                                },
                                {
                                    "name": "search #2",
                                    "clients": 1,
                                    "operation": "search",
                                    "warmup-iterations": 1000,
                                    "iterations": 2000,
                                    "target-throughput": 200
                                },
                                {
                                    "name": "search #3",
                                    "clients": 1,
                                    "operation": "search",
                                    "iterations": 1
                                }
                            ]
                        }
                    }
                ]
            }
        ]
    }""")

    def test_post_processes_track_spec(self):
        track_specification = {
            "indices": [
                {
                    "name": "test-index",
                    "body": "test-index-body.json",
                },
            ],
            "corpora": [
                {
                    "name": "unittest-reduce-to-1k-documents",
                    "documents": [
                        {
                            "source-file": "documents.json.bz2",
                            "document-count": 1001,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        }
                    ],
                },
                {
                    "name": "unittest-keep-less-than-1k-documents",
                    "documents": [
                        {
                            "source-file": "documents.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        }
                    ],
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                    "bulk-size": 5000,
                },
                {
                    "name": "search",
                    "operation-type": "search",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "description": "Default challenge",
                    "schedule": [
                        {
                            "clients": 8,
                            "operation": "index-append",
                            "warmup-time-period": 100,
                            "time-period": 240,
                        },
                        {
                            "parallel": {
                                "tasks": [
                                    {
                                        "name": "search #1",
                                        "clients": 4,
                                        "operation": "search",
                                        "warmup-iterations": 1000,
                                        "iterations": 2000,
                                        "target-interval": 30,
                                    },
                                    {
                                        "name": "search #2",
                                        "clients": 1,
                                        "operation": "search",
                                        "warmup-iterations": 1000,
                                        "iterations": 2000,
                                        "target-throughput": 200,
                                    },
                                    {
                                        "name": "search #3",
                                        "clients": 1,
                                        "operation": "search",
                                        "iterations": 1,
                                    },
                                ]
                            }
                        },
                    ],
                }
            ],
        }

        expected_post_processed = {
            "indices": [
                {
                    "name": "test-index",
                    "body": "test-index-body.json",
                },
            ],
            "corpora": [
                {
                    "name": "unittest-reduce-to-1k-documents",
                    "documents": [
                        {"source-file": "documents-1k.json.bz2", "document-count": 1000},
                    ],
                },
                {
                    "name": "unittest-keep-less-than-1k-documents",
                    "documents": [
                        {
                            "source-file": "documents.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        },
                    ],
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                    "bulk-size": 5000,
                },
                {
                    "name": "search",
                    "operation-type": "search",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "description": "Default challenge",
                    "schedule": [
                        {
                            "clients": 8,
                            "operation": "index-append",
                            "warmup-time-period": 0,
                            "time-period": 10,
                        },
                        {
                            "parallel": {
                                "tasks": [
                                    {
                                        "name": "search #1",
                                        "clients": 4,
                                        "operation": "search",
                                        "warmup-iterations": 4,
                                        "iterations": 4,
                                    },
                                    {
                                        "name": "search #2",
                                        "clients": 1,
                                        "operation": "search",
                                        "warmup-iterations": 1,
                                        "iterations": 1,
                                    },
                                    {
                                        "name": "search #3",
                                        "clients": 1,
                                        "operation": "search",
                                        "iterations": 1,
                                    },
                                ]
                            }
                        },
                    ],
                }
            ],
        }

        complete_track_params = loader.CompleteTrackParams()
        index_body = (
            '{"settings": {"index.number_of_shards": {{ number_of_shards | default(5) }}, '
            '"index.number_of_replicas": {{ number_of_replicas | default(0)}} }}'
        )

        cfg = config.Config()
        cfg.add(config.Scope.application, "track", "test.mode.enabled", True)

        expected = self.as_track(
            expected_post_processed,
            complete_track_params=complete_track_params,
            index_body=index_body,
        )
        actual = loader.TestModeTrackProcessor(cfg).on_after_load_track(
            self.as_track(
                track_specification,
                complete_track_params=complete_track_params,
                index_body=index_body,
            )
        )
        assert actual == expected

        assert complete_track_params.sorted_track_defined_params == ["number_of_replicas", "number_of_shards"]

    def test_post_processes_otlp_corpora(self):
        def otlp_documents(archive, number_of_documents):
            return track.Documents(
                source_format=track.Documents.SOURCE_FORMAT_OTLP_METRICS,
                document_file="metrics.otlp.json",
                document_archive=archive,
                number_of_documents=number_of_documents,
                compressed_size_in_bytes=100 if archive else None,
                uncompressed_size_in_bytes=10000,
            )

        compressed = otlp_documents("metrics.otlp.json.zst", 1001)
        uncompressed = otlp_documents(None, 1001)
        small = otlp_documents("metrics.otlp.json.zst", 1000)
        t = track.Track(name="unittest", corpora=[track.DocumentCorpus("otlp", documents=[compressed, uncompressed, small])])

        cfg = config.Config()
        cfg.add(config.Scope.application, "track", "test.mode.enabled", True)
        loader.TestModeTrackProcessor(cfg).on_after_load_track(t)

        assert compressed.document_archive == "metrics.otlp-1k.json.zst"
        assert compressed.document_file == "metrics.otlp-1k.json"
        assert uncompressed.document_archive is None
        assert uncompressed.document_file == "metrics.otlp-1k.json"
        for docs in (compressed, uncompressed):
            assert docs.number_of_documents == 1000
            assert docs.compressed_size_in_bytes is None
            assert docs.uncompressed_size_in_bytes is None

        assert small.document_archive == "metrics.otlp.json.zst"
        assert small.document_file == "metrics.otlp.json"
        assert small.number_of_documents == 1000
        assert small.compressed_size_in_bytes == 100
        assert small.uncompressed_size_in_bytes == 10000

    def as_track(self, track_specification, track_params=None, complete_track_params=None, index_body=None):
        reader = loader.TrackSpecificationReader(
            track_params=track_params,
            complete_track_params=complete_track_params,
            source=io.DictStringFileSourceFactory({"/mappings/test-index-body.json": [index_body]}),
        )
        return reader("unittest", track_specification, "/mappings")


class TestTrackPath:
    @mock.patch("os.path.exists")
    def test_sets_absolute_path(self, path_exists):
        path_exists.return_value = True

        cfg = config.Config()
        cfg.add(config.Scope.application, "benchmarks", "local.dataset.cache", "/data")

        default_challenge = track.Challenge(
            "default",
            default=True,
            schedule=[track.Task(name="index", operation=track.Operation("index", operation_type=track.OperationType.Bulk), clients=4)],
        )
        another_challenge = track.Challenge("other", default=False)
        t = track.Track(
            name="u",
            challenges=[another_challenge, default_challenge],
            corpora=[
                track.DocumentCorpus(
                    "unittest",
                    documents=[
                        track.Documents(
                            source_format=track.Documents.SOURCE_FORMAT_BULK,
                            document_file="docs/documents.json",
                            document_archive="docs/documents.json.bz2",
                        )
                    ],
                )
            ],
            indices=[track.Index(name="test")],
        )

        loader.set_absolute_data_path(cfg, t)

        assert t.corpora[0].documents[0].document_file == "/data/unittest/docs/documents.json"
        assert t.corpora[0].documents[0].document_archive == "/data/unittest/docs/documents.json.bz2"

    @mock.patch("esrally.track.loader._otlp_gzip_preferences_for_corpus", return_value={False})
    @mock.patch("os.path.exists")
    def test_otlp_resolves_via_pb_when_json_missing(self, path_exists, gzip_prefs):
        # OTLP corpora are special: the hot path only needs the .pb (and .pb.offset). If we
        # downloaded just the .pb (no source JSON), document_file would otherwise stay None and
        # the param source would later try to open "None.pb".
        def fake_exists(path: str) -> bool:
            # JSON doesn't exist locally; only the .pb does
            return path.endswith(".pb")

        path_exists.side_effect = fake_exists

        cfg = config.Config()
        cfg.add(config.Scope.application, "benchmarks", "local.dataset.cache", "/data")

        t = track.Track(
            name="u",
            corpora=[
                track.DocumentCorpus(
                    "otlp",
                    documents=[
                        track.Documents(
                            source_format=track.Documents.SOURCE_FORMAT_OTLP_METRICS,
                            document_file="metrics.otlp.json",
                        )
                    ],
                )
            ],
        )

        loader.set_absolute_data_path(cfg, t)

        # document_file points to where the JSON would be — so the derived .pb path is correct
        assert t.corpora[0].documents[0].document_file == "/data/otlp/metrics.otlp.json"

    @mock.patch("esrally.track.loader._otlp_gzip_preferences_for_corpus", return_value={True})
    @mock.patch("os.path.exists")
    def test_otlp_resolves_via_pbgz_when_json_missing(self, path_exists, gzip_prefs):
        path_exists.side_effect = lambda path: path.endswith(".pbgz")

        cfg = config.Config()
        cfg.add(config.Scope.application, "benchmarks", "local.dataset.cache", "/data")
        t = track.Track(
            name="u",
            corpora=[
                track.DocumentCorpus(
                    "otlp",
                    documents=[
                        track.Documents(
                            source_format=track.Documents.SOURCE_FORMAT_OTLP_METRICS,
                            document_file="metrics.otlp.json",
                        )
                    ],
                )
            ],
        )

        loader.set_absolute_data_path(cfg, t)

        assert t.corpora[0].documents[0].document_file == "/data/otlp/metrics.otlp.json"

    @mock.patch("os.path.exists")
    def test_bulk_does_not_resolve_via_derived_files(self, path_exists):
        path_exists.side_effect = lambda path: path.endswith(".pb")

        cfg = config.Config()
        cfg.add(config.Scope.application, "benchmarks", "local.dataset.cache", "/data")
        t = track.Track(
            name="u",
            corpora=[
                track.DocumentCorpus(
                    "bulk",
                    documents=[track.Documents(source_format=track.Documents.SOURCE_FORMAT_BULK, document_file="docs.json")],
                )
            ],
        )

        loader.set_absolute_data_path(cfg, t)

        assert t.corpora[0].documents[0].document_file is None

    @staticmethod
    def _otlp_track(challenges=None):
        return track.Track(
            name="u",
            challenges=challenges,
            corpora=[
                track.DocumentCorpus(
                    "otlp",
                    documents=[
                        track.Documents(
                            source_format=track.Documents.SOURCE_FORMAT_OTLP_METRICS,
                            document_file="m.json",
                            number_of_documents=10,
                        )
                    ],
                )
            ],
        )

    @staticmethod
    def _resolve_otlp(t, existing_files):
        with (
            mock.patch("esrally.track.loader.data_dir", return_value=["/track", "/corpus"]),
            mock.patch("os.path.exists", side_effect=lambda path: path in existing_files),
        ):
            loader.set_absolute_data_path(config.Config(), t)
        return t.corpora[0].documents[0].document_file

    @mock.patch("esrally.track.loader._otlp_gzip_preferences_for_corpus", return_value={True})
    def test_otlp_ignores_variant_not_required_by_challenge(self, gzip_prefs):
        resolved = self._resolve_otlp(self._otlp_track(), {"/track/m.json.pb", "/corpus/m.json.pbgz"})

        assert resolved == "/corpus/m.json"

    @mock.patch("esrally.track.loader._otlp_gzip_preferences_for_corpus", return_value={True, False})
    def test_otlp_requires_all_variants_in_same_root(self, gzip_prefs):
        resolved = self._resolve_otlp(self._otlp_track(), {"/track/m.json.pb", "/corpus/m.json.pb", "/corpus/m.json.pbgz"})

        assert resolved == "/corpus/m.json"

    @mock.patch("esrally.track.loader._otlp_gzip_preferences_for_corpus", return_value={True})
    def test_otlp_prefers_prepared_files_over_source_file(self, gzip_prefs):
        resolved = self._resolve_otlp(self._otlp_track(), {"/corpus/m.json", "/track/m.json.pbgz"})

        assert resolved == "/track/m.json"

    @mock.patch("esrally.track.loader._otlp_gzip_preferences_for_corpus", return_value={True})
    def test_otlp_does_not_resolve_without_prepared_files(self, gzip_prefs):
        resolved = self._resolve_otlp(self._otlp_track(), {"/track/m.json", "/corpus/m.json", "/corpus/m.json.pb"})

        assert resolved is None

    @pytest.mark.parametrize(
        "selected_challenge, expected",
        [
            ("gzipped", "/corpus/m.json"),
            ("plain", "/track/m.json"),
        ],
    )
    def test_otlp_resolves_variant_of_selected_challenge(self, selected_challenge, expected):
        def challenge(name, gzip):
            op = track.Operation(f"ingest-{name}", operation_type="otlp-ingest", params={"gzip": gzip})
            return track.Challenge(
                name,
                default=name == "gzipped",
                selected=name == selected_challenge,
                schedule=[track.Task(name=f"ingest-{name}", operation=op)],
            )

        t = self._otlp_track(challenges=[challenge("gzipped", True), challenge("plain", False)])

        resolved = self._resolve_otlp(t, {"/track/m.json.pb", "/corpus/m.json.pbgz"})

        assert resolved == expected


class TestTrackFilter:
    def filter(self, track_specification, *, include_tasks=None, exclude_tasks=None):
        cfg = config.Config()
        cfg.add(config.Scope.application, "track", "include.tasks", include_tasks)
        cfg.add(config.Scope.application, "track", "exclude.tasks", exclude_tasks)

        processor = loader.TaskFilterTrackProcessor(cfg)
        return processor.on_after_load_track(track_specification)

    def test_rejects_invalid_syntax(self):
        with pytest.raises(exceptions.SystemSetupError) as exc:
            self.filter(track_specification=None, include_tasks=["valid", "a:b:c"])
        assert exc.value.args[0] == "Invalid format for filtered tasks: [a:b:c]"

    def test_rejects_unknown_filter_type(self):
        with pytest.raises(exceptions.SystemSetupError) as exc:
            self.filter(track_specification=None, include_tasks=["valid", "op-type:index"])
        assert exc.value.args[0] == "Invalid format for filtered tasks: [op-type:index]. Expected [type] but got [op-type]."

    def test_filters_tasks(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index", "auto-managed": False}],
            "operations": [
                {
                    "name": "create-index",
                    "operation-type": "create-index",
                },
                {
                    "name": "bulk-index",
                    "operation-type": "bulk",
                },
                {
                    "name": "node-stats",
                    "operation-type": "node-stats",
                },
                {
                    "name": "cluster-stats",
                    "operation-type": "custom-operation-type",
                },
                {
                    "name": "match-all",
                    "operation-type": "search",
                    "body": {
                        "query": {
                            "match_all": {},
                        },
                    },
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "operation": "create-index",
                        },
                        {
                            "parallel": {
                                "tasks": [
                                    {
                                        "name": "index-1",
                                        "operation": "bulk-index",
                                    },
                                    {
                                        "name": "index-2",
                                        "operation": "bulk-index",
                                    },
                                    {
                                        "name": "index-3",
                                        "operation": "bulk-index",
                                    },
                                    {
                                        "name": "match-all-parallel",
                                        "operation": "match-all",
                                    },
                                ]
                            }
                        },
                        {
                            "operation": "node-stats",
                        },
                        {
                            "name": "match-all-serial",
                            "operation": "match-all",
                        },
                        {
                            "name": "cluster-stats",
                            "operation": "cluster-stats",
                        },
                        {
                            "parallel": {
                                "tasks": [
                                    {
                                        "name": "query-filtered",
                                        "tags": "include-me",
                                        "operation": "match-all",
                                    },
                                    {
                                        "name": "index-4",
                                        "tags": ["include-me", "bulk-task"],
                                        "operation": "bulk-index",
                                    },
                                    {
                                        "name": "index-5",
                                        "operation": "bulk-index",
                                    },
                                ]
                            }
                        },
                        {
                            "name": "final-cluster-stats",
                            "operation": "cluster-stats",
                            "tags": "include-me",
                        },
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader()
        full_track = reader("unittest", track_specification, "/mappings")
        assert len(full_track.challenges[0].schedule) == 7

        filtered_track = self.filter(
            full_track,
            include_tasks=[
                "index-3",
                "type:search",
                # Filtering should also work for non-core operation types.
                "type:custom-operation-type",
                "tag:include-me",
            ],
        )

        schedule = filtered_track.challenges[0].schedule
        assert len(schedule) == 5
        assert [t.name for t in schedule[0].tasks] == ["index-3", "match-all-parallel"]
        assert schedule[1].name == "match-all-serial"
        assert schedule[2].name == "cluster-stats"
        assert [t.name for t in schedule[3].tasks] == ["query-filtered", "index-4"]
        assert schedule[4].name == "final-cluster-stats"

    def test_filters_exclude_tasks(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                    "auto-managed": False,
                },
            ],
            "operations": [
                {
                    "name": "create-index",
                    "operation-type": "create-index",
                },
                {
                    "name": "bulk-index",
                    "operation-type": "bulk",
                },
                {
                    "name": "node-stats",
                    "operation-type": "node-stats",
                },
                {
                    "name": "cluster-stats",
                    "operation-type": "custom-operation-type",
                },
                {
                    "name": "match-all",
                    "operation-type": "search",
                    "body": {
                        "query": {
                            "match_all": {},
                        },
                    },
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "operation": "create-index",
                        },
                        {
                            "parallel": {
                                "tasks": [
                                    {
                                        "name": "index-1",
                                        "operation": "bulk-index",
                                    },
                                    {
                                        "name": "index-2",
                                        "operation": "bulk-index",
                                    },
                                    {
                                        "name": "index-3",
                                        "operation": "bulk-index",
                                    },
                                    {
                                        "name": "match-all-parallel",
                                        "operation": "match-all",
                                    },
                                ]
                            }
                        },
                        {
                            "operation": "node-stats",
                        },
                        {
                            "name": "match-all-serial",
                            "operation": "match-all",
                        },
                        {
                            "operation": "cluster-stats",
                        },
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader()
        full_track = reader("unittest", track_specification, "/mappings")
        assert len(full_track.challenges[0].schedule) == 5

        filtered_track = self.filter(full_track, exclude_tasks=["index-3", "type:search", "create-index"])

        schedule = filtered_track.challenges[0].schedule
        assert len(schedule) == 3
        assert [t.name for t in schedule[0].tasks] == ["index-1", "index-2"]
        assert schedule[1].name == "node-stats"
        assert schedule[2].name == "cluster-stats"

    def test_unmatched_exclude_runs_everything(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                    "auto-managed": False,
                },
            ],
            "operations": [
                {
                    "name": "create-index",
                    "operation-type": "create-index",
                },
                {
                    "name": "bulk-index",
                    "operation-type": "bulk",
                },
                {
                    "name": "node-stats",
                    "operation-type": "node-stats",
                },
                {
                    "name": "cluster-stats",
                    "operation-type": "custom-operation-type",
                },
                {
                    "name": "match-all",
                    "operation-type": "search",
                    "body": {
                        "query": {
                            "match_all": {},
                        },
                    },
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "operation": "create-index",
                        },
                        {
                            "operation": "bulk-index",
                        },
                        {
                            "operation": "node-stats",
                        },
                        {
                            "name": "match-all-serial",
                            "operation": "match-all",
                        },
                        {
                            "operation": "cluster-stats",
                        },
                    ],
                }
            ],
        }

        reader = loader.TrackSpecificationReader()
        full_track = reader("unittest", track_specification, "/mappings")
        assert len(full_track.challenges[0].schedule) == 5

        expected_schedule = full_track.challenges[0].schedule.copy()
        filtered_track = self.filter(full_track, exclude_tasks=["nothing"])

        schedule = filtered_track.challenges[0].schedule
        assert schedule == expected_schedule

    def test_unmatched_include_runs_nothing(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                    "auto-managed": False,
                },
            ],
            "operations": [
                {
                    "name": "create-index",
                    "operation-type": "create-index",
                },
                {
                    "name": "bulk-index",
                    "operation-type": "bulk",
                },
                {
                    "name": "node-stats",
                    "operation-type": "node-stats",
                },
                {
                    "name": "cluster-stats",
                    "operation-type": "custom-operation-type",
                },
                {
                    "name": "match-all",
                    "operation-type": "search",
                    "body": {
                        "query": {
                            "match_all": {},
                        },
                    },
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "operation": "create-index",
                        },
                        {
                            "operation": "bulk-index",
                        },
                        {
                            "operation": "node-stats",
                        },
                        {
                            "name": "match-all-serial",
                            "operation": "match-all",
                        },
                        {
                            "operation": "cluster-stats",
                        },
                    ],
                }
            ],
        }

        reader = loader.TrackSpecificationReader()
        full_track = reader("unittest", track_specification, "/mappings")
        assert len(full_track.challenges[0].schedule) == 5

        expected_schedule = []
        filtered_track = self.filter(full_track, include_tasks=["nothing"])

        schedule = filtered_track.challenges[0].schedule
        assert schedule == expected_schedule


class TestServerlessTrackFilter:
    TRACK_SPECIFICATION = {
        "description": "description for unit test",
        "indices": [{"name": "test-index", "auto-managed": False}],
        "operations": [
            {
                "name": "create-index",
                "operation-type": "create-index",
            },
            {
                "name": "bulk-index",
                "operation-type": "bulk",
            },
            {
                "name": "node-stats",
                "operation-type": "node-stats",
            },
            {
                "name": "cluster-stats",
                "operation-type": "custom-operation-type",
            },
            {
                "name": "load-posts",
                "operation-type": "composite",
                "requests": [],
            },
        ],
        "challenges": [
            {
                "name": "default-challenge",
                "schedule": [
                    {
                        "operation": "create-index",
                    },
                    {
                        "operation": {
                            "operation-type": "bulk-index",
                            "run-on-serverless": False,
                        }
                    },
                    {
                        "parallel": {
                            "tasks": [
                                {
                                    "name": "index-1",
                                    "operation": "bulk-index",
                                },
                                {
                                    "name": "match-all-parallel",
                                    "operation": "match-all",
                                },
                            ]
                        }
                    },
                    {
                        "operation": "shrink-index",
                    },
                    {
                        "operation": {
                            "operation-type": "create-index-template",
                            "run-on-serverless": True,
                        }
                    },
                    {
                        "operation": "node-stats",
                    },
                    {
                        "operation": "cluster-stats",
                    },
                    {
                        "name": "load-posts",
                        "operation": "load-posts",
                    },
                ],
            }
        ],
    }

    def filter(self, track_specification, *, serverless_mode, serverless_operator):
        cfg = config.Config()
        cfg.add(config.Scope.application, "driver", "serverless.mode", serverless_mode)
        cfg.add(config.Scope.application, "driver", "serverless.operator", serverless_operator)

        processor = loader.ServerlessFilterTrackProcessor(cfg)
        return processor.on_after_load_track(track_specification)

    def test_noop_if_not_serverless(self):
        filtered_track = self.filter(track_specification={"foo": "bar"}, serverless_mode=False, serverless_operator=False)
        assert filtered_track == {"foo": "bar"}

    def test_no_message_if_no_filter(self):
        track_specification = {
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [],
                }
            ]
        }
        reader = loader.TrackSpecificationReader()
        full_track = reader("unittest", copy.deepcopy(track_specification), "/mappings")
        filtered_track = self.filter(full_track, serverless_mode=True, serverless_operator=True)
        assert filtered_track.challenges[0].serverless_info == []

    def test_filters_tasks_operator_false(self):
        reader = loader.TrackSpecificationReader()
        full_track = reader("unittest", copy.deepcopy(self.TRACK_SPECIFICATION), "/mappings")
        assert len(full_track.challenges[0].schedule) == 8

        filtered_track = self.filter(full_track, serverless_mode=True, serverless_operator=False)
        assert filtered_track.challenges[0].serverless_info == [
            "Treating parallel task in challenge [default-challenge] as public.",
            "Excluding [bulk-index], [shrink-index], [node-stats] as challenge [default-challenge] is run on serverless.",
        ]

        schedule = filtered_track.challenges[0].schedule
        assert len(schedule) == 5
        assert schedule[0].name == "create-index"
        assert [t.name for t in schedule[1].tasks] == ["index-1", "match-all-parallel"]
        assert schedule[2].name == "create-index-template"
        assert schedule[3].name == "cluster-stats"
        assert schedule[4].name == "load-posts"

    def test_filters_tasks_operator_true(self):
        reader = loader.TrackSpecificationReader()
        full_track = reader("unittest", copy.deepcopy(self.TRACK_SPECIFICATION), "/mappings")
        assert len(full_track.challenges[0].schedule) == 8

        filtered_track = self.filter(full_track, serverless_mode=True, serverless_operator=True)
        assert filtered_track.challenges[0].serverless_info == [
            "Treating parallel task in challenge [default-challenge] as public.",
            "Excluding [bulk-index], [shrink-index] as challenge [default-challenge] is run on serverless.",
        ]

        schedule = filtered_track.challenges[0].schedule
        assert len(schedule) == 6
        assert schedule[0].name == "create-index"
        assert [t.name for t in schedule[1].tasks] == ["index-1", "match-all-parallel"]
        assert schedule[2].name == "create-index-template"
        assert schedule[3].name == "node-stats"
        assert schedule[4].name == "cluster-stats"
        assert schedule[5].name == "load-posts"


# pylint: disable=too-many-public-methods
class TestTrackSpecificationReaderIngestPipelines:
    @staticmethod
    def _write_pipeline(directory, file_name, content):
        directory.mkdir(parents=True, exist_ok=True)
        text = content if isinstance(content, str) else json.dumps(content)
        (directory / file_name).write_text(text, encoding="utf-8")

    @staticmethod
    def _read_operation(track_dir, operation):
        reader = loader.TrackSpecificationReader()
        reader.name = "unittest"
        reader.base_path = str(track_dir)
        return reader.parse_operation(operation)

    def test_reads_one_definition_per_file_named_after_file(self, tmp_path):
        pipeline_dir = tmp_path / "pipelines"
        self._write_pipeline(pipeline_dir, "set-foo.json", {"processors": [{"set": {"field": "foo", "value": "bar"}}]})
        self._write_pipeline(pipeline_dir, "geoip.json", {"processors": [{"geoip": {"field": "clientip"}}]})
        # does not match the pattern and must be ignored
        self._write_pipeline(pipeline_dir, "README.md", "not a pipeline")

        op = self._read_operation(
            tmp_path, {"name": "create-all", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*.json"}
        )

        # sorted by file path for a deterministic order
        assert op.params["pipeline-definitions"] == [
            ("geoip", {"processors": [{"geoip": {"field": "clientip"}}]}),
            ("set-foo", {"processors": [{"set": {"field": "foo", "value": "bar"}}]}),
        ]

    def test_absolute_pattern_ignores_track_directory(self, tmp_path):
        self._write_pipeline(tmp_path / "elsewhere", "only.json", {"processors": []})
        track_dir = tmp_path / "track"
        track_dir.mkdir()

        op = self._read_operation(
            track_dir,
            {"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": str(tmp_path / "elsewhere" / "*.json")},
        )

        assert op.params["pipeline-definitions"] == [("only", {"processors": []})]

    def test_does_not_render_mustache_templates_with_jinja(self, tmp_path):
        body = {"processors": [{"set": {"field": "full", "value": "{{first}} {{last}}"}}]}
        self._write_pipeline(tmp_path / "pipelines", "mustache.json", body)

        op = self._read_operation(tmp_path, {"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*.json"})

        assert op.params["pipeline-definitions"] == [("mustache", body)]

    def test_definitions_survive_pickling(self, tmp_path):
        self._write_pipeline(tmp_path / "pipelines", "set-foo.json", {"processors": []})
        reader = loader.TrackSpecificationReader()
        spec = {
            "operations": [{"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*.json"}],
            "challenges": [{"name": "default", "default": True, "schedule": [{"operation": "op"}]}],
        }
        t = reader("unittest", spec, str(tmp_path), spec_file=str(tmp_path / "track.json"))

        restored = pickle.loads(pickle.dumps(t))

        task = restored.challenges[0].schedule[0]
        assert task.operation.params["pipeline-definitions"] == [("set-foo", {"processors": []})]

    def test_track_directory_with_glob_characters_is_taken_literally(self, tmp_path):
        track_dir = tmp_path / "track[1]"
        self._write_pipeline(track_dir / "pipelines", "set-foo.json", {"processors": []})

        op = self._read_operation(track_dir, {"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*.json"})

        assert op.params["pipeline-definitions"] == [("set-foo", {"processors": []})]

    def test_ignores_directories_matching_the_pattern(self, tmp_path):
        pipeline_dir = tmp_path / "pipelines"
        self._write_pipeline(pipeline_dir, "set-foo.json", {"processors": []})
        (pipeline_dir / "archived").mkdir()

        op = self._read_operation(tmp_path, {"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*"})

        assert op.params["pipeline-definitions"] == [("set-foo", {"processors": []})]

    def test_raises_if_only_directories_match(self, tmp_path):
        (tmp_path / "pipelines" / "archived").mkdir(parents=True)

        with pytest.raises(loader.TrackSyntaxError, match="No ingest pipeline files match the pattern"):
            self._read_operation(tmp_path, {"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*"})

    def test_raises_if_files_in_different_directories_share_a_pipeline_id(self, tmp_path):
        self._write_pipeline(tmp_path / "pipelines" / "a", "common.json", {"processors": []})
        self._write_pipeline(tmp_path / "pipelines" / "b", "common.json", {"processors": []})

        with pytest.raises(
            loader.TrackSyntaxError, match=r"ingest pipeline \[common\] from more than one file: \[.*a/common\.json\], \[.*b/common\.json\]"
        ):
            self._read_operation(tmp_path, {"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*/*.json"})

    def test_raises_if_files_with_different_extensions_share_a_pipeline_id(self, tmp_path):
        self._write_pipeline(tmp_path / "pipelines", "same.json", {"processors": []})
        self._write_pipeline(tmp_path / "pipelines", "same.txt", {"processors": []})

        with pytest.raises(loader.TrackSyntaxError, match=r"ingest pipeline \[same\] from more than one file"):
            self._read_operation(tmp_path, {"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*"})

    def test_raises_if_no_file_matches(self, tmp_path):
        with pytest.raises(loader.TrackSyntaxError, match=r"No ingest pipeline files match the pattern \[.*pipelines/\*\.json\]"):
            self._read_operation(tmp_path, {"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*.json"})

    def test_raises_on_invalid_json(self, tmp_path):
        self._write_pipeline(tmp_path / "pipelines", "broken.json", '{"processors": [')

        with pytest.raises(loader.TrackSyntaxError, match=r"Ingest pipeline file \[.*broken\.json\] does not contain valid JSON"):
            self._read_operation(tmp_path, {"name": "op", "operation-type": "create-ingest-pipelines", "pipelines": "pipelines/*.json"})

    def test_raises_if_pipelines_missing(self, tmp_path):
        with pytest.raises(loader.TrackSyntaxError, match="Please set the property 'pipelines'"):
            self._read_operation(tmp_path, {"name": "op", "operation-type": "create-ingest-pipelines"})


class TestTrackSpecificationReader:
    def test_description_is_optional(self):
        track_specification = {
            # no description here
            "challenges": []
        }
        reader = loader.TrackSpecificationReader()

        resulting_track = reader("unittest", track_specification, "/mappings")
        assert resulting_track.name == "unittest"
        assert resulting_track.description == ""

    def test_can_read_track_info(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "data-streams": [],
            "corpora": [],
            "operations": [],
            "challenges": [],
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert resulting_track.name == "unittest"
        assert resulting_track.description == "description for unit test"

    def test_document_count_mandatory_if_file_present(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "corpora": [
                {
                    "name": "test",
                    "base-url": "https://localhost/data",
                    "documents": [
                        {"source-file": "documents-main.json.bz2"},
                    ],
                },
            ],
            "challenges": [],
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == "Track 'unittest' is invalid. Mandatory element 'document-count' is missing."

    def test_unknown_source_format(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index"}],
            "corpora": [
                {
                    "name": "test",
                    "documents": [{"source-format": "unknown", "source-file": "docs.json", "document-count": 5}],
                },
            ],
            "challenges": [],
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == "Track 'unittest' is invalid. Unknown source-format [unknown] in document corpus [test]."

    def test_parse_otlp_document_set(self):
        track_specification = {
            "description": "description for unit test",
            "corpora": [
                {
                    "name": "otlp",
                    "base-url": "https://localhost/data",
                    "documents": [
                        {
                            "source-format": track.Documents.SOURCE_FORMAT_OTLP_METRICS,
                            "source-file": "metrics.otlp.json.zst",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 2000,
                        }
                    ],
                },
            ],
            "challenges": [],
        }
        reader = loader.TrackSpecificationReader()
        docs = reader("unittest", track_specification, "/mappings").corpora[0].documents[0]
        assert docs.source_format == track.Documents.SOURCE_FORMAT_OTLP_METRICS
        assert docs.document_archive == "metrics.otlp.json.zst"
        assert docs.document_file == "metrics.otlp.json"
        assert docs.base_url == "https://localhost/data"
        assert docs.number_of_documents == 10
        assert docs.compressed_size_in_bytes == 100
        assert docs.uncompressed_size_in_bytes == 2000
        assert docs.target_index is None
        assert docs.target_data_stream is None

    def test_parse_with_mixed_warmup_iterations_and_measurement(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                    "body": "index.json",
                }
            ],
            "corpora": [
                {
                    "name": "test",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        }
                    ],
                }
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                    "bulk-size": 5000,
                }
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "clients": 8,
                            "operation": "index-append",
                            "warmup-iterations": 3,
                            "time-period": 60,
                        },
                    ],
                }
            ],
        }

        reader = loader.TrackSpecificationReader(
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/index.json": ['{"mappings": {"docs": "empty-for-test"}}'],
                }
            )
        )
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. Operation 'index-append' in challenge 'default-challenge' defines 3 warmup "
            "iterations and a time period of 60 seconds but mixing time periods and iterations is not allowed."
        )

    def test_parse_with_mixed_iterations_and_ramp_up(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index", "body": "index.json"}],
            "corpora": [
                {
                    "name": "test",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        }
                    ],
                }
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                    "bulk-size": 5000,
                }
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "clients": 8,
                            "operation": "index-append",
                            "ramp-up-time-period": 120,
                            "warmup-iterations": 3,
                            "iterations": 5,
                        }
                    ],
                }
            ],
        }

        reader = loader.TrackSpecificationReader(
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/index.json": ['{"mappings": {"docs": "empty-for-test"}}'],
                }
            )
        )
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. Operation 'index-append' in challenge 'default-challenge' "
            "defines a ramp-up time period of 120 seconds as well as 3 warmup iterations and 5 iterations "
            "but mixing time periods and iterations is not allowed."
        )

    def test_parse_missing_challenge_or_challenges(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                    "body": "index.json",
                },
            ],
            "corpora": [
                {
                    "name": "test",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        }
                    ],
                }
            ],
            # no challenge or challenges element
        }
        reader = loader.TrackSpecificationReader(
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/index.json": ['{"mappings": {"docs": "empty-for-test"}}'],
                }
            )
        )
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. You must define 'challenge', 'challenges' or 'schedule' but none is specified."
        )

    def test_parse_challenge_and_challenges_are_defined(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index", "body": "index.json"}],
            "corpora": [
                {
                    "name": "test",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        }
                    ],
                }
            ],
            # We define both. Note that challenges without any properties would not pass JSON schema validation but we don't test this here.
            "challenge": {},
            "challenges": [],
        }
        reader = loader.TrackSpecificationReader(
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/index.json": ['{"mappings": {"docs": "empty-for-test"}}'],
                }
            )
        )
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. Multiple out of 'challenge', 'challenges' or 'schedule' are defined but only "
            "one of them is allowed."
        )

    def test_parse_with_mixed_warmup_time_period_and_iterations(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                    "body": "index.json",
                },
            ],
            "corpora": [
                {
                    "name": "test",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        }
                    ],
                }
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "index",
                    "bulk-size": 5000,
                }
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "clients": 8,
                            "operation": "index-append",
                            "warmup-time-period": 20,
                            "iterations": 1000,
                        },
                    ],
                }
            ],
        }

        reader = loader.TrackSpecificationReader(
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/index.json": ['{"mappings": {"docs": "empty-for-test"}}'],
                }
            )
        )
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. Operation 'index-append' in challenge 'default-challenge' defines a warmup time "
            "period of 20 seconds and 1000 iterations but mixing time periods and iterations is not allowed."
        )

    def test_parse_duplicate_implicit_task_names(self):
        track_specification = {
            "description": "description for unit test",
            "operations": [
                {
                    "name": "search",
                    "operation-type": "search",
                    "index": "_all",
                },
            ],
            "challenge": {
                "name": "default-challenge",
                "schedule": [
                    {
                        "operation": "search",
                        "clients": 1,
                    },
                    {
                        "operation": "search",
                        "clients": 2,
                    },
                ],
            },
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. Challenge 'default-challenge' contains multiple tasks with the name 'search'. Please"
            " use the task's name property to assign a unique name for each task."
        )

    def test_parse_duplicate_explicit_task_names(self):
        track_specification = {
            "description": "description for unit test",
            "operations": [
                {
                    "name": "search",
                    "operation-type": "search",
                    "index": "_all",
                },
            ],
            "challenge": {
                "name": "default-challenge",
                "schedule": [
                    {
                        "name": "duplicate-task-name",
                        "operation": "search",
                        "clients": 1,
                    },
                    {
                        "name": "duplicate-task-name",
                        "operation": "search",
                        "clients": 2,
                    },
                ],
            },
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. Challenge 'default-challenge' contains multiple tasks with the name "
            "'duplicate-task-name'. Please use the task's name property to assign a unique name for each task."
        )

    def test_load_invalid_index_body(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "index-historical",
                    "body": "body.json",
                },
            ],
            "corpora": [
                {
                    "name": "test",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        }
                    ],
                }
            ],
            "schedule": [
                {
                    "clients": 8,
                    "operation": {
                        "name": "index-append",
                        "operation-type": "index",
                        "bulk-size": 5000,
                    },
                },
            ],
        }
        reader = loader.TrackSpecificationReader(
            track_params={"number_of_shards": 3},
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/body.json": [
                        """
            {
                "settings": {
                    "number_of_shards": {{ number_of_shards }}
                },
                "mappings": {
                    "_doc": "no closing quotation mark!!,
                }
            }
            """
                    ]
                }
            ),
        )
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == "Could not load file template for 'definition for index index-historical in body.json'"

    def test_parse_unique_task_names(self):
        track_specification = {
            "description": "description for unit test",
            "operations": [
                {
                    "name": "search",
                    "operation-type": "search",
                    "index": "_all",
                },
            ],
            "challenge": {
                "name": "default-challenge",
                "schedule": [
                    {
                        "name": "search-one-client",
                        "operation": "search",
                        "clients": 1,
                    },
                    {
                        "name": "search-two-clients",
                        "operation": "search",
                        "clients": 2,
                    },
                ],
            },
        }
        reader = loader.TrackSpecificationReader(selected_challenge="default-challenge")
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert resulting_track.name == "unittest"
        challenge = resulting_track.challenges[0]
        assert challenge.selected
        schedule = challenge.schedule
        assert len(schedule) == 2
        assert schedule[0].name == "search-one-client"
        assert schedule[0].operation.name == "search"
        assert schedule[1].name == "search-two-clients"
        assert schedule[1].operation.name == "search"

    def test_parse_indices_valid_track_specification(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "index-historical",
                    "body": "body.json",
                },
            ],
            "corpora": [
                {
                    "name": "test",
                    "base-url": "https://localhost/data",
                    "meta": {"test-corpus": True},
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                            "target-index": "index-historical",
                            "meta": {"test-docs": True, "role": "main"},
                        },
                        {
                            "source-file": "documents-secondary.json.bz2",
                            "includes-action-and-meta-data": True,
                            "document-count": 20,
                            "compressed-bytes": 200,
                            "uncompressed-bytes": 20000,
                            "meta": {"test-docs": True, "role": "secondary"},
                        },
                    ],
                }
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "index",
                    "bulk-size": 5000,
                    "meta": {"append": True},
                },
                {
                    "name": "search",
                    "operation-type": "search",
                    "index": "index-historical",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "description": "Default challenge",
                    "meta": {"mixed": True, "max-clients": 8},
                    "schedule": [
                        {
                            "clients": 8,
                            "operation": "index-append",
                            "meta": {"operation-index": 0},
                        },
                        {
                            "clients": 1,
                            "operation": "search",
                        },
                    ],
                }
            ],
        }
        complete_track_params = loader.CompleteTrackParams()
        reader = loader.TrackSpecificationReader(
            track_params={"number_of_shards": 3},
            complete_track_params=complete_track_params,
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/body.json": [
                        """
            {
                "settings": {
                    "number_of_shards": {{ number_of_shards }}
                },
                "mappings": {
                    "main": "empty-for-test",
                    "secondary": "empty-for-test"
                }
            }
            """
                    ]
                }
            ),
        )
        resulting_track = reader("unittest", track_specification, "/mappings")
        # j2 variables defined in the track -- used for checking mismatching user track params
        assert complete_track_params.sorted_track_defined_params == ["number_of_shards"]
        assert resulting_track.name == "unittest"
        assert resulting_track.description == "description for unit test"
        # indices
        assert len(resulting_track.indices) == 1
        assert resulting_track.indices[0].name == "index-historical"
        assert {
            "settings": {
                "number_of_shards": 3,
            },
            "mappings": {
                "main": "empty-for-test",
                "secondary": "empty-for-test",
            },
        } == resulting_track.indices[0].body
        # corpora
        assert len(resulting_track.corpora) == 1
        assert resulting_track.corpora[0].name == "test"
        assert resulting_track.corpora[0].meta_data == {"test-corpus": True}
        assert len(resulting_track.corpora[0].documents) == 2

        docs_primary = resulting_track.corpora[0].documents[0]
        assert track.Documents.SOURCE_FORMAT_BULK == docs_primary.source_format
        assert docs_primary.document_file == "documents-main.json"
        assert docs_primary.document_archive == "documents-main.json.bz2"
        assert docs_primary.base_url == "https://localhost/data"
        assert not docs_primary.includes_action_and_meta_data
        assert docs_primary.number_of_documents == 10
        assert docs_primary.compressed_size_in_bytes == 100
        assert docs_primary.uncompressed_size_in_bytes == 10000
        assert docs_primary.target_index == "index-historical"
        assert docs_primary.meta_data == {"test-docs": True, "role": "main"}

        docs_secondary = resulting_track.corpora[0].documents[1]
        assert track.Documents.SOURCE_FORMAT_BULK == docs_secondary.source_format
        assert docs_secondary.document_file == "documents-secondary.json"
        assert docs_secondary.document_archive == "documents-secondary.json.bz2"
        assert docs_secondary.base_url == "https://localhost/data"
        assert docs_secondary.includes_action_and_meta_data
        assert docs_secondary.number_of_documents == 20
        assert docs_secondary.compressed_size_in_bytes == 200
        assert docs_secondary.uncompressed_size_in_bytes == 20000
        # This is defined by the action-and-meta-data line!
        assert docs_secondary.target_index is None
        assert docs_secondary.meta_data == {"test-docs": True, "role": "secondary"}

        # challenges
        assert len(resulting_track.challenges) == 1
        assert resulting_track.challenges[0].name == "default-challenge"
        assert resulting_track.challenges[0].description == "Default challenge"
        assert resulting_track.challenges[0].meta_data == {"mixed": True, "max-clients": 8}
        assert resulting_track.challenges[0].schedule[0].operation.meta_data == {"append": True}
        assert resulting_track.challenges[0].schedule[0].meta_data == {"operation-index": 0}

    def test_parse_data_streams_valid_track_specification(self):
        track_specification = {
            "description": "description for unit test",
            "data-streams": [{"name": "data-stream-historical"}],
            "corpora": [
                {
                    "name": "test",
                    "base-url": "https://localhost/data",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                            "target-data-stream": "data-stream-historical",
                        },
                        {
                            "source-file": "documents-secondary.json.bz2",
                            "includes-action-and-meta-data": True,
                            "document-count": 20,
                            "compressed-bytes": 200,
                            "uncompressed-bytes": 20000,
                        },
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                            "target-data-stream": "data-stream-historical",
                        },
                    ],
                }
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "index",
                    "bulk-size": 5000,
                    "meta": {"append": True},
                },
                {
                    "name": "search",
                    "operation-type": "search",
                    "data-stream": "data-stream-historical",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "description": "Default challenge",
                    "meta": {
                        "mixed": True,
                        "max-clients": 8,
                    },
                    "schedule": [
                        {
                            "clients": 8,
                            "operation": "index-append",
                            "meta": {"operation-index": 0},
                        },
                        {
                            "clients": 1,
                            "operation": "search",
                        },
                    ],
                }
            ],
        }
        complete_track_params = loader.CompleteTrackParams()
        reader = loader.TrackSpecificationReader(complete_track_params=complete_track_params)
        resulting_track = reader("unittest", track_specification, "/mappings")
        # j2 variables defined in the track -- used for checking mismatching user track params
        assert resulting_track.name == "unittest"
        assert resulting_track.description == "description for unit test"
        # data streams
        assert len(resulting_track.data_streams) == 1
        assert resulting_track.data_streams[0].name == "data-stream-historical"
        # corpora
        assert len(resulting_track.corpora) == 1
        assert resulting_track.corpora[0].name == "test"
        assert len(resulting_track.corpora[0].documents) == 3

        docs_primary = resulting_track.corpora[0].documents[0]
        assert track.Documents.SOURCE_FORMAT_BULK == docs_primary.source_format
        assert docs_primary.document_file == "documents-main.json"
        assert docs_primary.document_archive == "documents-main.json.bz2"
        assert docs_primary.base_url == "https://localhost/data"
        assert not docs_primary.includes_action_and_meta_data
        assert docs_primary.number_of_documents == 10
        assert docs_primary.compressed_size_in_bytes == 100
        assert docs_primary.uncompressed_size_in_bytes == 10000
        assert docs_primary.target_data_stream == "data-stream-historical"
        assert docs_primary.target_index is None

        docs_secondary = resulting_track.corpora[0].documents[1]
        assert track.Documents.SOURCE_FORMAT_BULK == docs_secondary.source_format
        assert docs_secondary.document_file == "documents-secondary.json"
        assert docs_secondary.document_archive == "documents-secondary.json.bz2"
        assert docs_secondary.base_url == "https://localhost/data"
        assert docs_secondary.includes_action_and_meta_data
        assert docs_secondary.number_of_documents == 20
        assert docs_secondary.compressed_size_in_bytes == 200
        assert docs_secondary.uncompressed_size_in_bytes == 20000
        # This is defined by the action-and-meta-data line!
        assert docs_secondary.target_data_stream is None
        assert docs_secondary.target_index is None

        docs_tertiary = resulting_track.corpora[0].documents[2]
        assert track.Documents.SOURCE_FORMAT_BULK == docs_tertiary.source_format
        assert docs_tertiary.document_file == "documents-main.json"
        assert docs_tertiary.document_archive == "documents-main.json.bz2"
        assert docs_tertiary.base_url == "https://localhost/data"
        assert not docs_tertiary.includes_action_and_meta_data
        assert docs_tertiary.number_of_documents == 10
        assert docs_tertiary.compressed_size_in_bytes == 100
        assert docs_tertiary.target_index is None
        assert docs_tertiary.target_data_stream == "data-stream-historical"

        # challenges
        assert len(resulting_track.challenges) == 1
        assert resulting_track.challenges[0].name == "default-challenge"
        assert resulting_track.challenges[0].description == "Default challenge"
        assert resulting_track.challenges[0].meta_data == {"mixed": True, "max-clients": 8}
        assert resulting_track.challenges[0].schedule[0].operation.meta_data == {"append": True}
        assert resulting_track.challenges[0].schedule[0].meta_data == {"operation-index": 0}

    def test_parse_valid_without_types(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "index-historical",
                    "body": "body.json",
                    # no type information here
                }
            ],
            "corpora": [
                {
                    "name": "test",
                    "base-url": "https://localhost/data",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        },
                    ],
                }
            ],
            "schedule": [
                {
                    "clients": 8,
                    "operation": {
                        "name": "index-append",
                        "operation-type": "bulk",
                        "bulk-size": 5000,
                    },
                },
            ],
        }
        reader = loader.TrackSpecificationReader(
            track_params={"number_of_shards": 3},
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/body.json": [
                        """
            {
                "settings": {
                    "number_of_shards": {{ number_of_shards }}
                }
            }
            """
                    ]
                }
            ),
        )
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert resulting_track.name == "unittest"
        assert resulting_track.description == "description for unit test"
        # indices
        assert len(resulting_track.indices) == 1
        assert resulting_track.indices[0].name == "index-historical"
        assert resulting_track.indices[0].body == {
            "settings": {
                "number_of_shards": 3,
            },
        }
        # corpora
        assert len(resulting_track.corpora) == 1
        assert resulting_track.corpora[0].name == "test"
        assert len(resulting_track.corpora[0].documents) == 1

        docs_primary = resulting_track.corpora[0].documents[0]
        assert track.Documents.SOURCE_FORMAT_BULK == docs_primary.source_format
        assert docs_primary.document_file == "documents-main.json"
        assert docs_primary.document_archive == "documents-main.json.bz2"
        assert docs_primary.base_url == "https://localhost/data"
        assert not docs_primary.includes_action_and_meta_data
        assert docs_primary.number_of_documents == 10
        assert docs_primary.compressed_size_in_bytes == 100
        assert docs_primary.uncompressed_size_in_bytes == 10000
        assert docs_primary.target_index == "index-historical"
        assert docs_primary.target_data_stream is None

        # challenges
        assert len(resulting_track.challenges) == 1

    def test_parse_invalid_data_streams_with_indices(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "index-historical",
                    # no type information here
                }
            ],
            "data-streams": [
                {
                    "name": "historical-data-stream",
                },
            ],
            "corpora": [
                {
                    "name": "test",
                    "base-url": "https://localhost/data",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        },
                    ],
                }
            ],
            "schedule": [
                {
                    "clients": 8,
                    "operation": {
                        "name": "index-append",
                        "operation-type": "bulk",
                        "bulk-size": 5000,
                    },
                }
            ],
        }
        complete_track_params = loader.CompleteTrackParams()
        reader = loader.TrackSpecificationReader(complete_track_params=complete_track_params)
        with pytest.raises(loader.TrackSyntaxError):
            reader("unittest", track_specification, "/mapping")

    def test_parse_invalid_data_streams_with_target_index(self):
        track_specification = {
            "description": "description for unit test",
            "data-streams": [
                {
                    "name": "historical-data-stream",
                },
            ],
            "corpora": [
                {
                    "name": "test",
                    "base-url": "https://localhost/data",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                            "target-index": "historical-index",
                        },
                    ],
                }
            ],
            "schedule": [
                {
                    "clients": 8,
                    "operation": {
                        "name": "index-append",
                        "operation-type": "bulk",
                        "bulk-size": 5000,
                    },
                },
            ],
        }
        complete_track_params = loader.CompleteTrackParams()
        reader = loader.TrackSpecificationReader(complete_track_params=complete_track_params)
        with pytest.raises(loader.TrackSyntaxError):
            reader("unittest", track_specification, "/mapping")

    def test_parse_invalid_no_data_stream_target(self):
        track_specification = {
            "description": "description for unit test",
            "data-streams": [
                {
                    "name": "historical-data-stream",
                },
                {
                    "name": "historical-data-stream-2",
                },
            ],
            "corpora": [
                {
                    "name": "test",
                    "base-url": "https://localhost/data",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        }
                    ],
                }
            ],
            "schedule": [
                {
                    "clients": 8,
                    "operation": {
                        "name": "index-append",
                        "operation-type": "bulk",
                        "bulk-size": 5000,
                    },
                },
            ],
        }
        complete_track_params = loader.CompleteTrackParams()
        reader = loader.TrackSpecificationReader(complete_track_params=complete_track_params)
        with pytest.raises(loader.TrackSyntaxError):
            reader("unittest", track_specification, "/mapping")

    def test_parse_valid_without_indices(self):
        track_specification = {
            "description": "description for unit test",
            "data-streams": [{"name": "historical-data-stream"}],
            "corpora": [
                {
                    "name": "test",
                    "base-url": "https://localhost/data",
                    "documents": [
                        {
                            "source-file": "documents-main.json.bz2",
                            "document-count": 10,
                            "compressed-bytes": 100,
                            "uncompressed-bytes": 10000,
                        },
                    ],
                }
            ],
            "schedule": [
                {
                    "clients": 8,
                    "operation": {
                        "name": "index-append",
                        "operation-type": "bulk",
                        "bulk-size": 5000,
                    },
                },
            ],
        }
        reader = loader.TrackSpecificationReader(
            track_params={"number_of_shards": 3},
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/body.json": [
                        """
                {
                    "settings": {
                        "number_of_shards": {{ number_of_shards }}
                    }
                }
                """
                    ]
                }
            ),
        )
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert resulting_track.name == "unittest"
        assert resulting_track.description == "description for unit test"
        # indices
        assert len(resulting_track.indices) == 0
        # data streams
        assert len(resulting_track.data_streams) == 1
        assert resulting_track.data_streams[0].name == "historical-data-stream"
        # corpora
        assert len(resulting_track.corpora) == 1
        assert resulting_track.corpora[0].name == "test"
        assert len(resulting_track.corpora[0].documents) == 1

        docs_primary = resulting_track.corpora[0].documents[0]
        assert track.Documents.SOURCE_FORMAT_BULK == docs_primary.source_format
        assert docs_primary.document_file == "documents-main.json"
        assert docs_primary.document_archive == "documents-main.json.bz2"
        assert docs_primary.base_url == "https://localhost/data"
        assert not docs_primary.includes_action_and_meta_data
        assert docs_primary.number_of_documents == 10
        assert docs_primary.compressed_size_in_bytes == 100
        assert docs_primary.uncompressed_size_in_bytes == 10000
        assert docs_primary.target_data_stream == "historical-data-stream"
        assert docs_primary.target_index is None

        # challenges
        assert len(resulting_track.challenges) == 1

    def test_parse_valid_track_specification_with_index_template(self):
        track_specification = {
            "description": "description for unit test",
            "templates": [
                {
                    "name": "my-index-template",
                    "index-pattern": "*",
                    "template": "default-template.json",
                },
            ],
            "operations": [],
            "challenges": [],
        }
        complete_track_params = loader.CompleteTrackParams()
        reader = loader.TrackSpecificationReader(
            track_params={"index_pattern": "*"},
            complete_track_params=complete_track_params,
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/default-template.json": [
                        """
                {
                    "index_patterns": [ "{{index_pattern}}"],
                    "settings": {
                        "number_of_shards": {{ number_of_shards | default(1) }}
                    }
                }
                """
                    ],
                }
            ),
        )
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert complete_track_params.sorted_track_defined_params == ["index_pattern", "number_of_shards"]
        assert resulting_track.name == "unittest"
        assert resulting_track.description == "description for unit test"
        assert len(resulting_track.indices) == 0
        assert len(resulting_track.templates) == 1
        assert resulting_track.templates[0].name == "my-index-template"
        assert resulting_track.templates[0].pattern == "*"
        assert resulting_track.templates[0].content == {
            "index_patterns": ["*"],
            "settings": {
                "number_of_shards": 1,
            },
        }
        assert len(resulting_track.challenges) == 0

    def test_parse_valid_track_specification_with_composable_template(self):
        track_specification = {
            "description": "description for unit test",
            "composable-templates": [
                {
                    "name": "my-index-template",
                    "index-pattern": "*",
                    "template": "default-template.json",
                },
            ],
            "component-templates": [
                {
                    "name": "my-component-template-1",
                    "template": "component-template-1.json",
                },
                {
                    "name": "my-component-template-2",
                    "template": "component-template-2.json",
                },
            ],
            "operations": [],
            "challenges": [],
        }
        complete_track_params = loader.CompleteTrackParams()
        reader = loader.TrackSpecificationReader(
            track_params={"index_pattern": "logs-*", "number_of_replicas": 1},
            complete_track_params=complete_track_params,
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/default-template.json": [
                        """
                        {
                            "index_patterns": [ "{{index_pattern}}"],
                            "template": {
                                "settings": {
                                    "number_of_shards": {{ number_of_shards | default(1) }}
                                }
                            },
                            "composed_of": ["my-component-template-1", "my-component-template-2"]
                        }
                        """
                    ],
                    "/mappings/component-template-1.json": [
                        """
                        {
                            "template": {
                                "settings": {
                                  "index.number_of_shards": 2
                                }
                            }
                        }
                        """
                    ],
                    "/mappings/component-template-2.json": [
                        """
                        {
                            "template": {
                                "settings": {
                                  {%- if build_flavor == "test" %}
                                  "index.number_of_replicas": {{ number_of_replicas }}
                                  {%- else %}
                                  "index.number_of_replicas": 99
                                  {%- endif %}
                                },
                                "mappings": {
                                  "properties": {
                                    "@timestamp": {
                                      "type": "date"
                                    }
                                  }
                                }
                              }
                        }
                        """
                    ],
                }
            ),
            build_flavor="test",
        )
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert ["index_pattern", "number_of_replicas", "number_of_shards"] == complete_track_params.sorted_track_defined_params
        assert resulting_track.name == "unittest"
        assert resulting_track.description == "description for unit test"
        assert len(resulting_track.indices) == 0
        assert len(resulting_track.composable_templates) == 1
        assert len(resulting_track.component_templates) == 2
        assert resulting_track.composable_templates[0].name == "my-index-template"
        assert resulting_track.composable_templates[0].pattern == "*"
        assert resulting_track.component_templates[0].name == "my-component-template-1"
        assert resulting_track.component_templates[1].name == "my-component-template-2"
        assert resulting_track.composable_templates[0].content == {
            "index_patterns": ["logs-*"],
            "template": {
                "settings": {
                    "number_of_shards": 1,
                },
            },
            "composed_of": [
                "my-component-template-1",
                "my-component-template-2",
            ],
        }
        assert resulting_track.component_templates[0].content == {
            "template": {
                "settings": {
                    "index.number_of_shards": 2,
                },
            },
        }
        assert resulting_track.component_templates[1].content == {
            "template": {
                "settings": {"index.number_of_replicas": 1},
                "mappings": {
                    "properties": {
                        "@timestamp": {"type": "date"},
                    },
                },
            },
        }
        assert len(resulting_track.challenges) == 0

    def test_parse_valid_track_specification_with_composable_template_path(self):
        track_specification = {
            "description": "description for unit test",
            "composable-templates": [
                {
                    "name": "my-index-template",
                    "index-pattern": "*",
                    "template": "default-template.json",
                    "template-path": "index_template",
                },
            ],
            "component-templates": [
                {
                    "name": "my-component-template-1",
                    "template": "component-template-1.json",
                    "template-path": "component_template",
                },
                {
                    "name": "my-component-template-2",
                    "template": "component-template-2.json",
                    "template-path": "component_template",
                },
            ],
            "operations": [],
            "challenges": [],
        }
        complete_track_params = loader.CompleteTrackParams()
        reader = loader.TrackSpecificationReader(
            track_params={"index_pattern": "logs-*", "number_of_replicas": 1},
            complete_track_params=complete_track_params,
            source=io.DictStringFileSourceFactory(
                {
                    "/mappings/default-template.json": [
                        """
                        {
                            "index_template": {
                                "index_patterns": [ "{{index_pattern}}"],
                                "template": {
                                    "settings": {
                                        "number_of_shards": {{ number_of_shards | default(1) }}
                                    }
                                },
                                "composed_of": ["my-component-template-1", "my-component-template-2"]
                            }
                        }
                        """
                    ],
                    "/mappings/component-template-1.json": [
                        """
                        {
                            "component_template": {
                                "template": {
                                    "settings": {
                                      "index.number_of_shards": 2
                                    }
                                }
                            }
                        }
                        """
                    ],
                    "/mappings/component-template-2.json": [
                        """
                        {
                            "component_template": {
                            "template": {
                                "settings": {
                                  "index.number_of_replicas": {{ number_of_replicas }}
                                },
                                "mappings": {
                                  "properties": {
                                    "@timestamp": {
                                      "type": "date"
                                    }
                                  }
                                }
                              }
                            }
                        }
                        """
                    ],
                }
            ),
        )
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert ["index_pattern", "number_of_replicas", "number_of_shards"] == complete_track_params.sorted_track_defined_params
        assert resulting_track.name == "unittest"
        assert resulting_track.description == "description for unit test"
        assert len(resulting_track.indices) == 0
        assert len(resulting_track.composable_templates) == 1
        assert len(resulting_track.component_templates) == 2
        assert resulting_track.composable_templates[0].name == "my-index-template"
        assert resulting_track.composable_templates[0].pattern == "*"
        assert resulting_track.component_templates[0].name == "my-component-template-1"
        assert resulting_track.component_templates[1].name == "my-component-template-2"
        assert resulting_track.composable_templates[0].content == {
            "index_patterns": ["logs-*"],
            "template": {
                "settings": {
                    "number_of_shards": 1,
                },
            },
            "composed_of": [
                "my-component-template-1",
                "my-component-template-2",
            ],
        }
        assert resulting_track.component_templates[0].content == {
            "template": {
                "settings": {
                    "index.number_of_shards": 2,
                },
            },
        }
        assert resulting_track.component_templates[1].content == {
            "template": {
                "settings": {"index.number_of_replicas": 1},
                "mappings": {
                    "properties": {
                        "@timestamp": {"type": "date"},
                    },
                },
            },
        }
        assert len(resulting_track.challenges) == 0

    def test_parse_invalid_track_specification_with_composable_template(self):
        track_specification = {
            "description": "description for unit test",
            "component-templates": [
                {
                    "name": "my-component-template-2",
                },
            ],
            "operations": [],
            "challenges": [],
        }
        complete_track_params = loader.CompleteTrackParams()
        reader = loader.TrackSpecificationReader(
            track_params={"index_pattern": "logs-*", "number_of_replicas": 1}, complete_track_params=complete_track_params
        )
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == "Track 'unittest' is invalid. Mandatory element 'template' is missing."

    def test_unique_challenge_names(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index"}],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "test-challenge",
                    "description": "Some challenge",
                    "default": True,
                    "schedule": [{"operation": "index-append"}],
                },
                {
                    "name": "test-challenge",
                    "description": "Another challenge with the same name",
                    "schedule": [{"operation": "index-append"}],
                },
            ],
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == "Track 'unittest' is invalid. Duplicate challenge with name 'test-challenge'."

    def test_not_more_than_one_default_challenge_possible(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "description": "Default challenge",
                    "default": True,
                    "schedule": [{"operation": "index-append"}],
                },
                {
                    "name": "another-challenge",
                    "description": "See if we can sneek it in as another default",
                    "default": True,
                    "schedule": [{"operation": "index-append"}],
                },
            ],
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. Both 'default-challenge' and 'another-challenge' are defined as default challenges. "
            "Please define only one of them as default."
        )

    def test_at_least_one_default_challenge(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "challenge",
                    "schedule": [
                        {"operation": "index-append"},
                    ],
                },
                {
                    "name": "another-challenge",
                    "schedule": [
                        {"operation": "index-append"},
                    ],
                },
            ],
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. No default challenge specified. Please edit the track and add \"default\": true "
            "to one of the challenges challenge, another-challenge."
        )

    def test_exactly_one_default_challenge(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "challenge",
                    "default": True,
                    "schedule": [
                        {"operation": "index-append"},
                    ],
                },
                {
                    "name": "another-challenge",
                    "schedule": [
                        {"operation": "index-append"},
                    ],
                },
            ],
        }
        reader = loader.TrackSpecificationReader(selected_challenge="another-challenge")
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert len(resulting_track.challenges) == 2
        assert resulting_track.challenges[0].name == "challenge"
        assert resulting_track.challenges[0].default
        assert not resulting_track.challenges[1].default
        assert resulting_track.challenges[1].selected

    def test_selects_sole_challenge_implicitly_as_default(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {"name": "test-index"},
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenge": {
                "name": "challenge",
                "schedule": [
                    {"operation": "index-append"},
                ],
            },
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert len(resulting_track.challenges) == 1
        assert resulting_track.challenges[0].name == "challenge"
        assert resulting_track.challenges[0].default
        assert resulting_track.challenges[0].selected

    def test_auto_generates_challenge_from_schedule(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "schedule": [
                {"operation": "index-append"},
            ],
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert len(resulting_track.challenges) == 1
        assert resulting_track.challenges[0].auto_generated
        assert resulting_track.challenges[0].default
        assert resulting_track.challenges[0].selected

    def test_inline_operations(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "challenge": {
                "name": "challenge",
                "schedule": [
                    # an operation with parameters still needs to define a type
                    {
                        "operation": {"operation-type": "bulk", "bulk-size": 5000},
                    },
                    # a parameterless operation can just use the operation type as implicit reference to the operation
                    {
                        "operation": "force-merge",
                    },
                ],
            },
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")

        challenge = resulting_track.challenges[0]
        assert len(challenge.schedule) == 2
        assert track.OperationType.Bulk.to_hyphenated_string() == challenge.schedule[0].operation.type
        assert track.OperationType.ForceMerge.to_hyphenated_string() == challenge.schedule[1].operation.type

    def test_supports_target_throughput(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenge": {
                "name": "default-challenge",
                "schedule": [
                    {
                        "operation": "index-append",
                        "target-throughput": 10,
                        "warmup-time-period": 120,
                        "ramp-up-time-period": 60,
                    },
                ],
            },
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")

        indexing_task = resulting_track.challenges[0].schedule[0]
        assert indexing_task.params["target-throughput"] == 10
        assert indexing_task.warmup_time_period == 120
        assert indexing_task.ramp_up_time_period == 60

    def test_supports_target_interval(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "operation": "index-append",
                            "target-interval": 5,
                        }
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert resulting_track.challenges[0].schedule[0].params["target-interval"] == 5

    def test_ramp_up_but_no_warmup(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenge": {
                "name": "default-challenge",
                "schedule": [
                    {
                        "operation": "index-append",
                        "target-throughput": 10,
                        "ramp-up-time-period": 60,
                    },
                ],
            },
        }

        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. Operation 'index-append' in challenge 'default-challenge' "
            "defines a ramp-up time period of 60 seconds but no warmup-time-period."
        )

    def test_warmup_shorter_than_ramp_up(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenge": {
                "name": "default-challenge",
                "schedule": [
                    {
                        "operation": "index-append",
                        "target-throughput": 10,
                        "ramp-up-time-period": 60,
                        "warmup-time-period": 59,
                    },
                ],
            },
        }

        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. The warmup-time-period of operation 'index-append' in "
            "challenge 'default-challenge' is 59 seconds but must be greater than or equal to the "
            "ramp-up-time-period of 60 seconds."
        )

    def test_parallel_tasks_with_default_values(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index"}],
            "operations": [
                {"name": "index-1", "operation-type": "bulk"},
                {"name": "index-2", "operation-type": "bulk"},
                {"name": "index-3", "operation-type": "bulk"},
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "warmup-time-period": 2400,
                                "time-period": 36000,
                                "ramp-up-time-period": 300,
                                "tasks": [
                                    {
                                        "operation": "index-1",
                                        "warmup-time-period": 300,
                                        "clients": 2,
                                    },
                                    {
                                        "operation": "index-2",
                                        "time-period": 3600,
                                        "clients": 4,
                                    },
                                    {
                                        "operation": "index-3",
                                        "target-throughput": 10,
                                        "clients": 16,
                                    },
                                ],
                            }
                        }
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")
        parallel_element = resulting_track.challenges[0].schedule[0]
        parallel_tasks = parallel_element.tasks

        assert parallel_element.clients == 22
        assert len(parallel_tasks) == 3

        assert parallel_tasks[0].operation.name == "index-1"
        assert parallel_tasks[0].ramp_up_time_period == 300
        assert parallel_tasks[0].warmup_time_period == 300
        assert parallel_tasks[0].time_period == 36000
        assert parallel_tasks[0].clients == 2
        assert "target-throughput" not in parallel_tasks[0].params

        assert parallel_tasks[1].operation.name == "index-2"
        assert parallel_tasks[1].ramp_up_time_period == 300
        assert parallel_tasks[1].warmup_time_period == 2400
        assert parallel_tasks[1].time_period == 3600
        assert parallel_tasks[1].clients == 4
        assert "target-throughput" not in parallel_tasks[1].params

        assert parallel_tasks[2].operation.name == "index-3"
        assert parallel_tasks[2].ramp_up_time_period == 300
        assert parallel_tasks[2].warmup_time_period == 2400
        assert parallel_tasks[2].time_period == 36000
        assert parallel_tasks[2].clients == 16
        assert parallel_tasks[2].params["target-throughput"] == 10

    def test_parallel_tasks_with_default_clients_does_not_propagate(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-1",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "warmup-time-period": 2400,
                                "time-period": 36000,
                                "clients": 2,
                                "tasks": [
                                    {
                                        "name": "index-1-1",
                                        "operation": "index-1",
                                    },
                                    {
                                        "name": "index-1-2",
                                        "operation": "index-1",
                                    },
                                    {
                                        "name": "index-1-3",
                                        "operation": "index-1",
                                    },
                                    {
                                        "name": "index-1-4",
                                        "operation": "index-1",
                                    },
                                ],
                            }
                        }
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")
        parallel_element = resulting_track.challenges[0].schedule[0]
        parallel_tasks = parallel_element.tasks

        # we will only have two clients *in total*
        assert parallel_element.clients == 2
        assert len(parallel_tasks) == 4
        for task in parallel_tasks:
            assert task.clients == 1

    def test_parallel_tasks_with_completed_by_set(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-1",
                    "operation-type": "bulk",
                },
                {
                    "name": "index-2",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "warmup-time-period": 2400,
                                "time-period": 36000,
                                "completed-by": "index-2",
                                "tasks": [
                                    {"operation": "index-1"},
                                    {"operation": "index-2"},
                                ],
                            }
                        }
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")
        parallel_element = resulting_track.challenges[0].schedule[0]
        parallel_tasks = parallel_element.tasks

        # we will only have two clients *in total*
        assert parallel_element.clients == 2
        assert len(parallel_tasks) == 2

        assert parallel_tasks[0].operation.name == "index-1"
        assert not parallel_tasks[0].completes_parent

        assert parallel_tasks[1].operation.name == "index-2"
        assert parallel_tasks[1].completes_parent

    def test_parallel_tasks_with_named_task_completed_by_set(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-1",
                    "operation-type": "bulk",
                },
                {
                    "name": "index-2",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "warmup-time-period": 2400,
                                "time-period": 36000,
                                "completed-by": "name-index-2",
                                "tasks": [
                                    {
                                        "name": "name-index-1",
                                        "operation": "index-1",
                                    },
                                    {
                                        "name": "name-index-2",
                                        "operation": "index-2",
                                    },
                                ],
                            }
                        }
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")
        parallel_element = resulting_track.challenges[0].schedule[0]
        parallel_tasks = parallel_element.tasks

        # we will only have two clients *in total*
        assert parallel_element.clients == 2
        assert len(parallel_tasks) == 2

        assert parallel_tasks[0].operation.name == "index-1"
        assert not parallel_tasks[0].completes_parent

        assert parallel_tasks[1].operation.name == "index-2"
        assert parallel_tasks[1].completes_parent

    def test_parallel_tasks_with_any_task_completed_by_set(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-1",
                    "operation-type": "bulk",
                },
                {
                    "name": "index-2",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "warmup-time-period": 2400,
                                "time-period": 36000,
                                "completed-by": "any",
                                "tasks": [
                                    {
                                        "name": "name-index-1",
                                        "operation": "index-1",
                                    },
                                    {
                                        "name": "name-index-2",
                                        "operation": "index-2",
                                    },
                                ],
                            }
                        }
                    ],
                }
            ],
        }

        reader = loader.TrackSpecificationReader()
        resulting_track = reader("unittest", track_specification, "/mappings")
        parallel_element = resulting_track.challenges[0].schedule[0]
        parallel_tasks = parallel_element.tasks

        # we will only have two clients *in total*
        assert parallel_element.clients == 2
        assert len(parallel_tasks) == 2

        assert parallel_tasks[0].operation.name == "index-1"
        assert parallel_tasks[0].any_completes_parent
        assert not parallel_tasks[0].completes_parent

        assert parallel_tasks[1].operation.name == "index-2"
        assert parallel_tasks[1].any_completes_parent
        assert not parallel_tasks[1].completes_parent

    def test_parallel_tasks_with_completed_by_set_no_task_matches(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-1",
                    "operation-type": "bulk",
                },
                {
                    "name": "index-2",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "completed-by": "non-existing-task",
                                "tasks": [
                                    {"operation": "index-1"},
                                    {"operation": "index-2"},
                                ],
                            },
                        }
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader()

        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. 'parallel' element for challenge 'default-challenge' is marked with 'completed-by' "
            "with task name 'non-existing-task' but no task with this name exists."
        )

    def test_parallel_tasks_with_completed_by_set_multiple_tasks_match(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-1",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "completed-by": "index-1",
                                "tasks": [
                                    {"operation": "index-1"},
                                    {"operation": "index-1"},
                                ],
                            },
                        },
                    ],
                }
            ],
        }
        reader = loader.TrackSpecificationReader()

        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. 'parallel' element for challenge 'default-challenge' contains multiple tasks with "
            "the name 'index-1' marked with 'completed-by' but only task is allowed to match."
        )

    def test_parallel_tasks_ramp_up_cannot_be_overridden(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index"}],
            "operations": [
                {"name": "index-1", "operation-type": "bulk"},
                {"name": "index-2", "operation-type": "bulk"},
            ],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "warmup-time-period": 2400,
                                "time-period": 36000,
                                "ramp-up-time-period": 2400,
                                "tasks": [
                                    {
                                        "name": "name-index-1",
                                        "operation": "index-1",
                                        "ramp-up-time-period": 500,
                                    },
                                    {
                                        "name": "name-index-2",
                                        "operation": "index-2",
                                    },
                                ],
                            }
                        }
                    ],
                }
            ],
        }

        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. task 'name-index-1' specifies a different ramp-up-time-period "
            "than its enclosing 'parallel' element in challenge 'default-challenge'."
        )

    def test_parallel_tasks_ramp_up_only_on_parallel(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index"}],
            "operations": [{"name": "index-1", "operation-type": "bulk"}, {"name": "index-2", "operation-type": "bulk"}],
            "challenges": [
                {
                    "name": "default-challenge",
                    "schedule": [
                        {
                            "parallel": {
                                "warmup-time-period": 2400,
                                "time-period": 36000,
                                "tasks": [
                                    {
                                        "name": "name-index-1",
                                        "operation": "index-1",
                                        "ramp-up-time-period": 500,
                                    },
                                    {"name": "name-index-2", "operation": "index-2"},
                                ],
                            }
                        }
                    ],
                }
            ],
        }

        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError) as exc:
            reader("unittest", track_specification, "/mappings")
        assert exc.value.args[0] == (
            "Track 'unittest' is invalid. task 'name-index-1' in 'parallel' element of challenge "
            "'default-challenge' specifies a ramp-up-time-period but it is only allowed on the 'parallel' "
            "element."
        )

    def test_propagate_parameters_to_challenge_level(self):
        track_specification = {
            "description": "description for unit test",
            "parameters": {
                "level": "track",
                "value": 7,
            },
            "indices": [
                {
                    "name": "test-index",
                },
            ],
            "operations": [
                {
                    "name": "index-append",
                    "operation-type": "bulk",
                },
            ],
            "challenges": [
                {
                    "name": "challenge",
                    "default": True,
                    "parameters": {
                        "level": "challenge",
                        "another-value": 17,
                    },
                    "schedule": [
                        {
                            "operation": "index-append",
                        },
                    ],
                },
                {
                    "name": "another-challenge",
                    "schedule": [
                        {
                            "operation": "index-append",
                        },
                    ],
                },
            ],
        }
        reader = loader.TrackSpecificationReader(selected_challenge="another-challenge")
        resulting_track = reader("unittest", track_specification, "/mappings")
        assert len(resulting_track.challenges) == 2
        assert resulting_track.challenges[0].name == "challenge"
        assert resulting_track.challenges[0].default
        assert resulting_track.challenges[0].parameters == {
            "level": "challenge",
            "value": 7,
            "another-value": 17,
        }

        assert not resulting_track.challenges[1].default
        assert resulting_track.challenges[1].selected
        assert resulting_track.challenges[1].parameters == {
            "level": "track",
            "value": 7,
        }

    def test_rejects_index_types(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index", "types": ["docs"]}],
            "corpora": [],
            "operations": [],
            "challenges": [],
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError, match=r"Track index 'test-index' specifies 'types'"):
            reader("unittest", track_specification, "/mappings")

    def test_rejects_corpus_target_type(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index"}],
            "corpora": [
                {
                    "name": "test-corpus",
                    "target-type": "docs",
                    "documents": [
                        {
                            "source-file": "documents.json.bz2",
                            "document-count": 10,
                            "target-index": "test-index",
                        }
                    ],
                }
            ],
            "operations": [],
            "challenges": [],
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError, match=r"Track corpus 'test-corpus' specifies 'target-type'"):
            reader("unittest", track_specification, "/mappings")

    def test_rejects_document_target_type(self):
        track_specification = {
            "description": "description for unit test",
            "indices": [{"name": "test-index"}],
            "corpora": [
                {
                    "name": "test-corpus",
                    "documents": [
                        {
                            "source-file": "documents.json.bz2",
                            "document-count": 10,
                            "target-index": "test-index",
                            "target-type": "docs",
                        }
                    ],
                }
            ],
            "operations": [],
            "challenges": [],
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError, match=r"documents.json.bz2.*specifies 'target-type'"):
            reader("unittest", track_specification, "/mappings")

    @pytest.mark.parametrize("operation_type", ["search", "scroll-search"])
    def test_rejects_search_operation_document_type(self, operation_type):
        track_specification = {
            "description": "description for unit test",
            "operations": [
                {
                    "name": "match-all",
                    "operation-type": operation_type,
                    "index": "test-index",
                    "type": "docs",
                    "body": {"query": {"match_all": {}}},
                }
            ],
            "challenges": [],
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError, match=r"Operation 'match-all' specifies 'type'"):
            reader("unittest", track_specification, "/mappings")

    def test_rejects_inline_search_operation_document_type(self):
        track_specification = {
            "description": "description for unit test",
            "operations": [],
            "challenge": {
                "name": "default-challenge",
                "schedule": [
                    {
                        "operation": {
                            "name": "match-all",
                            "operation-type": "search",
                            "index": "test-index",
                            "type": "docs",
                            "body": {"query": {"match_all": {}}},
                        },
                    },
                ],
            },
        }
        reader = loader.TrackSpecificationReader()
        with pytest.raises(loader.TrackSyntaxError, match=r"Operation 'match-all' specifies 'type'"):
            reader("unittest", track_specification, "/mappings")


class TestTrackPluginReader:
    def test_register_validator_forwards_to_registry(self):
        registry = mock.Mock()
        reader = loader.TrackPluginReader("/some/track/path", validator_registry=registry)

        def my_validator(params):
            pass

        reader.register_validator("my-challenge", my_validator)

        registry.assert_called_once_with("my-challenge", my_validator)

    def test_register_validator_without_registry_is_a_noop(self):
        reader = loader.TrackPluginReader("/some/track/path")
        # no validator_registry was provided, so forwarding must be skipped without raising
        reader.register_validator("my-challenge", lambda params: None)


class TestValidatorRegistrationWiring:
    @mock.patch("esrally.track.loader.TrackPluginReader")
    @mock.patch("esrally.track.loader.track_repo")
    def test_load_track_plugins_passes_validator_registry_to_reader(self, track_repo, plugin_reader_class):
        # short-circuit before load() so we only assert how the reader is constructed
        plugin_reader_class.return_value.can_load.return_value = False

        def my_register_validator(challenge_name, fn):
            pass

        loader.load_track_plugins(config.Config(), "unittest-track", register_validator=my_register_validator)

        # validator_registry is the 5th positional arg of TrackPluginReader.__init__
        assert plugin_reader_class.call_args.args[4] is my_register_validator

    @mock.patch("esrally.track.loader.load_track_plugins")
    @mock.patch("esrally.track.loader.TrackProcessorRegistry")
    @mock.patch("esrally.track.loader.TrackFileReader")
    def test_load_single_track_registers_params_validators(self, file_reader, track_processor_registry, load_track_plugins):
        # pylint: disable=protected-access
        load_track_plugins.return_value = False
        track_processor_registry.return_value.processors = []

        loader._load_single_track(config.Config(), mock.Mock(), "unittest-track")

        # the loader must wire the params validator registry so a track's register() can register validators
        assert load_track_plugins.call_args.kwargs["register_validator"] is params.register_validator


class MyMockTrackProcessor(loader.TrackProcessor):
    pass


class TestTrackProcessorRegistry:
    def test_default_track_processors(self):
        cfg = config.Config()
        cfg.add(config.Scope.application, "system", "offline.mode", False)
        cfg.add(config.Scope.application, "driver", "serverless.mode", False)
        cfg.add(config.Scope.application, "driver", "serverless.operator", False)
        tpr = loader.TrackProcessorRegistry(cfg)
        expected_defaults = [
            loader.TaskFilterTrackProcessor,
            loader.ServerlessFilterTrackProcessor,
            loader.TestModeTrackProcessor,
            loader.DefaultTrackPreparator,
        ]
        actual_defaults = [proc.__class__ for proc in tpr.processors]
        assert len(expected_defaults) == len(actual_defaults)

    def test_override_default_preparator(self):
        cfg = config.Config()
        cfg.add(config.Scope.application, "system", "offline.mode", False)
        cfg.add(config.Scope.application, "driver", "serverless.mode", False)
        cfg.add(config.Scope.application, "driver", "serverless.operator", False)
        tpr = loader.TrackProcessorRegistry(cfg)
        # call this once beforehand to make sure we don't "harden" the default in case calls are made out of order
        tpr.processors  # pylint: disable=pointless-statement
        tpr.register_track_processor(MyMockTrackProcessor())
        expected_processors = [
            loader.TaskFilterTrackProcessor,
            loader.ServerlessFilterTrackProcessor,
            loader.TestModeTrackProcessor,
            MyMockTrackProcessor,
        ]
        actual_processors = [proc.__class__ for proc in tpr.processors]
        assert len(expected_processors) == len(actual_processors)

    def test_allow_to_specify_default_preparator(self):
        cfg = config.Config()
        cfg.add(config.Scope.application, "system", "offline.mode", False)
        cfg.add(config.Scope.application, "driver", "serverless.mode", False)
        cfg.add(config.Scope.application, "driver", "serverless.operator", False)
        tpr = loader.TrackProcessorRegistry(cfg)
        tpr.register_track_processor(MyMockTrackProcessor())
        # should be idempotent now that we have a custom config
        tpr.processors  # pylint: disable=pointless-statement
        tpr.register_track_processor(loader.DefaultTrackPreparator())
        expected_processors = [
            loader.TaskFilterTrackProcessor,
            loader.ServerlessFilterTrackProcessor,
            loader.TestModeTrackProcessor,
            MyMockTrackProcessor,
            loader.DefaultTrackPreparator,
        ]
        actual_processors = [proc.__class__ for proc in tpr.processors]
        assert len(expected_processors) == len(actual_processors)


@dataclasses.dataclass
class InstallDependenciesCase:
    requirements: list[str]


@cases(
    empty=InstallDependenciesCase(requirements=[]),
    simple=InstallDependenciesCase(requirements=["pyyaml"]),
)
def test_install_dependencies(case: InstallDependenciesCase, monkeypatch: pytest.MonkeyPatch, tmpdir) -> None:
    # pylint: disable=protected-access
    monkeypatch.chdir(str(tmpdir))
    monkeypatch.setattr(paths, "logs", lambda: "./logs")
    monkeypatch.setattr(paths, "libs", lambda: "./libs")
    monkeypatch.setattr(console, "info", mock.create_autospec(console.info))
    constraints_path = os.path.join(str(tmpdir), "rally-constraints.txt")
    distribution = mock.Mock()
    distribution.locate_file.return_value = constraints_path
    distribution_mock = mock.create_autospec(loader.metadata.distribution, return_value=distribution)
    monkeypatch.setattr(loader.metadata, "distribution", distribution_mock)
    check_call_mock = mock.create_autospec(subprocess.check_call)
    monkeypatch.setattr(subprocess, "check_call", check_call_mock)
    os.makedirs(os.path.join(str(tmpdir), "logs"), exist_ok=True)
    loader._install_dependencies(case.requirements)

    if not case.requirements:
        check_call_mock.assert_not_called()
        distribution_mock.assert_not_called()
        return

    distribution_mock.assert_called_once_with("esrally")
    distribution.locate_file.assert_called_once_with("esrally/resources/rally-constraints.txt")
    check_call_mock.assert_called_once()
    install_command = check_call_mock.call_args.args[0]
    actual_constraints_path = install_command[install_command.index("--constraint") + 1]
    assert actual_constraints_path == constraints_path
    assert install_command == [
        sys.executable,
        "-m",
        "pip",
        "install",
        *case.requirements,
        "--upgrade",
        "--constraint",
        actual_constraints_path,
        "--target",
        "./libs",
    ]
    assert os.path.isfile("./logs/dependency.log")


@pytest.mark.parametrize("test_mode_enabled", [False, True])
def test_load_track_sets_test_mode(tmp_path, test_mode_enabled):
    track_dir = tmp_path / "test_mode_track"
    track_dir.mkdir()
    (track_dir / "track.json").write_text(
        json.dumps(
            {
                "version": 2,
                "challenges": [
                    {
                        "name": "default",
                        "default": True,
                        "schedule": [{"operation": {"operation-type": "cluster-health"}}],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    cfg = config.Config()
    cfg.add(config.Scope.application, "node", "rally.root", paths.rally_root())
    cfg.add(config.Scope.application, "track", "track.path", str(track_dir))
    cfg.add(config.Scope.application, "track", "challenge.name", "default")
    cfg.add(config.Scope.application, "system", "offline.mode", False)
    cfg.add(config.Scope.application, "driver", "serverless.mode", False)
    cfg.add(config.Scope.application, "driver", "serverless.operator", False)
    cfg.add(config.Scope.application, "track", "test.mode.enabled", test_mode_enabled)

    loaded_track = loader.load_track(cfg)

    assert loaded_track.test_mode is test_mode_enabled
    assert params.ParamSource(loaded_track, {}).test_mode is test_mode_enabled
