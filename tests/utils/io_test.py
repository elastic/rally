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
# pylint: disable=protected-access

import concurrent.futures
import gzip
import logging
import os
import re
import subprocess
import tempfile
from unittest import mock

import pytest

from esrally import exceptions
from esrally.utils import io


def mock_debian(args, fallback=None):
    if args[0] == "update-alternatives":
        return [
            "/usr/lib/jvm/java-7-openjdk-amd64/jre/bin/java",
            "/usr/lib/jvm/java-7-oracle/jre/bin/java",
            "/usr/lib/jvm/java-8-oracle/jre/bin/java",
            "/usr/lib/jvm/java-9-openjdk-amd64/bin/java",
        ]
    else:
        return fallback


def mock_red_hat(path):
    if path == "/etc/alternatives/java_sdk_1.8.0":
        return "/usr/lib/jvm/java-1.8.0-openjdk-1.8.0.91-5.b14.fc23.x86_64"
    else:
        return None


class TestIo:
    def test_normalize_path(self):
        assert io.normalize_path("/already/a/normalized/path") == "/already/a/normalized/path"
        assert io.normalize_path("/not/normalized/path/../") == "/not/normalized"
        assert io.normalize_path("~/Documents/..") == os.path.expanduser("~")

    @pytest.mark.parametrize(
        "args, expected",
        [
            (("file.txt",), "./file.txt"),
            (("file.txt", "/tmp"), "/tmp/file.txt"),
            (("dir/file.txt", "/tmp"), "dir/file.txt"),
            ((b"file.txt",), b"./file.txt"),
            ((b"file.txt", b"/tmp"), b"/tmp/file.txt"),
            ((b"dir/../file.txt",), b"./file.txt"),
            ((b"/not/normalized/path/../",), b"/not/normalized"),
        ],
    )
    def test_normalize_path_relative_to_cwd(self, args, expected):
        assert io.normalize_path(*args) == expected

    def test_archive(self):
        assert io.is_archive("/tmp/some-archive.tar.gz")
        assert io.is_archive("/tmp/some-archive.tgz")
        assert io.is_archive("/tmp/some-archive.zst")
        # Rally does not recognize .7z
        assert not io.is_archive("/tmp/some-archive.7z")
        assert not io.is_archive("/tmp/some.log")
        assert not io.is_archive("some.log")

    def test_has_extension(self):
        assert io.has_extension("/tmp/some-archive.tar.gz", ".tar.gz")
        assert not io.has_extension("/tmp/some-archive.tar.gz", ".gz")
        assert io.has_extension("/tmp/text.txt", ".txt")
        # no extension whatsoever
        assert not io.has_extension("/tmp/README", "README")


class TestDecompression:
    def test_decompresses_supported_file_formats(self):
        for ext in io.SUPPORTED_ARCHIVE_FORMATS:
            tmp_dir = tempfile.mkdtemp()
            archive_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "resources", f"test.txt{ext}")
            decompressed_path = os.path.join(tmp_dir, "test.txt")

            io.decompress(archive_path, target_directory=tmp_dir)

            assert (
                os.path.exists(decompressed_path) is True
            ), f"Could not decompress [{archive_path}] to [{decompressed_path}] (target file does not exist)"
            assert (
                self.read(decompressed_path) == "Sample text for DecompressionTests\n"
            ), f"Could not decompress [{archive_path}] to [{decompressed_path}] (target file is corrupt)"

    @mock.patch.object(io, "is_executable", return_value=False)
    def test_decompresses_supported_file_formats_with_lib_as_failover(self, mocked_is_executable):
        for ext in io.SUPPORTED_ARCHIVE_FORMATS:
            tmp_dir = tempfile.mkdtemp()
            archive_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "resources", f"test.txt{ext}")
            decompressed_path = os.path.join(tmp_dir, "test.txt")

            logger = logging.getLogger("esrally.utils.io")
            with mock.patch.object(logger, "warning") as mocked_console_warn:
                io.decompress(archive_path, target_directory=tmp_dir)

                assert (
                    os.path.exists(decompressed_path) is True
                ), f"Could not decompress [{archive_path}] to [{decompressed_path}] (target file does not exist)"
                assert (
                    self.read(decompressed_path) == "Sample text for DecompressionTests\n"
                ), f"Could not decompress [{archive_path}] to [{decompressed_path}] (target file is corrupt)"

            if ext in ["bz2", "gz", "zst"]:
                assert "not found in PATH. Using standard library, decompression will take longer." in mocked_console_warn.call_args[0][0]

    @mock.patch("subprocess.run")
    def test_decompress_manually_external_fails_if_tool_missing(self, mocked_run):
        base_path_without_extension = "corpus"
        archive_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "resources", "test.txt.bz2")
        tmp_dir = tempfile.mkdtemp()
        decompressor_bin = "pbzip2"
        decompress_cmd = f"{decompressor_bin} -d -k -m10000 -c ${archive_path}"
        stderr_msg = "Error details here"
        expected_err = "Failed to decompress [%s] with [%s]. Error [%s]. Falling back to standard library."
        mocked_run.side_effect = subprocess.CalledProcessError(cmd=decompress_cmd, returncode=1, stderr=stderr_msg)

        logger = logging.getLogger("esrally.utils.io")
        with mock.patch.object(logger, "warning") as mocked_warn_logger:
            result = io._do_decompress_manually_external(tmp_dir, archive_path, base_path_without_extension, [decompressor_bin])

        mocked_warn_logger.assert_called_once_with(expected_err, archive_path, decompress_cmd, stderr_msg)
        assert result is False

    def read(self, f):
        with open(f) as content_file:
            return content_file.read()


class TestFileOffsetTable:
    def _make_table(self, tmp_path, data_content, offset_content):
        data_file = tmp_path / "docs.json"
        data_file.write_text(data_content)
        offset_file = tmp_path / "docs.json.offset"
        if offset_content is not None:
            offset_file.write_text(offset_content)
            data_mtime = os.path.getmtime(data_file)
            os.utime(offset_file, (data_mtime + 1, data_mtime + 1))
        return io.FileOffsetTable(str(data_file), str(offset_file), "rt")

    def test_is_valid_with_well_formed_content(self, tmp_path):
        table = self._make_table(tmp_path, "line1\n", "0;0\n50000;1234\n100000;5678\n")
        assert table.is_valid() is True

    def test_is_valid_with_single_line(self, tmp_path):
        table = self._make_table(tmp_path, "line1\n", "0;0\n")
        assert table.is_valid() is True

    def test_is_valid_rejects_empty_file(self, tmp_path):
        table = self._make_table(tmp_path, "line1\n", "")
        assert table.is_valid() is False

    def test_is_valid_rejects_missing_offset_file(self, tmp_path):
        data_file = tmp_path / "docs.json"
        data_file.write_text("line1\n")
        table = io.FileOffsetTable(str(data_file), str(tmp_path / "docs.json.offset"), "rt")
        assert table.is_valid() is False

    def test_is_valid_rejects_wrong_separator(self, tmp_path):
        table = self._make_table(tmp_path, "line1\n", "0,0\n50000,1234\n")
        assert table.is_valid() is False

    def test_is_valid_rejects_non_integer_values(self, tmp_path):
        table = self._make_table(tmp_path, "line1\n", "abc;def\n")
        assert table.is_valid() is False

    def test_is_valid_rejects_extra_fields(self, tmp_path):
        table = self._make_table(tmp_path, "line1\n", "0;0;extra\n")
        assert table.is_valid() is False

    def test_try_download_returns_false_when_no_base_url(self, tmp_path):
        data_file = tmp_path / "docs.json"
        data_file.write_text("line1\n")
        table = io.FileOffsetTable(str(data_file), str(tmp_path / "docs.json.offset"), "rt")
        assert table.try_download_from_corpus_location(None) is False
        assert not (tmp_path / "docs.json.offset").exists()

    def test_try_download_returns_true_on_successful_download(self, tmp_path):
        data_file = tmp_path / "docs.json"
        data_file.write_text("line1\n")
        offset_file = tmp_path / "docs.json.offset"
        table = io.FileOffsetTable(str(data_file), str(offset_file), "rt")

        def fake_download(url, dest, **kwargs):
            with open(dest, "w"):
                pass

        with mock.patch("esrally.utils.net.download", side_effect=fake_download) as mock_dl:
            result = table.try_download_from_corpus_location("http://example.com/corpora")

        assert result is True
        mock_dl.assert_called_once_with(
            "http://example.com/corpora/docs.json.offset",
            str(offset_file),
        )

    def test_try_download_returns_false_on_download_failure(self, tmp_path):
        data_file = tmp_path / "docs.json"
        data_file.write_text("line1\n")
        table = io.FileOffsetTable(str(data_file), str(tmp_path / "docs.json.offset"), "rt")

        with mock.patch("esrally.utils.net.download", side_effect=Exception("404 Not Found")):
            result = table.try_download_from_corpus_location("http://example.com/corpora")

        assert result is False

    def test_try_download_strips_trailing_slash_from_base_url(self, tmp_path):
        data_file = tmp_path / "docs.json"
        data_file.write_text("line1\n")
        offset_file = tmp_path / "docs.json.offset"
        table = io.FileOffsetTable(str(data_file), str(offset_file), "rt")

        def fake_download(url, dest, **kwargs):
            with open(dest, "w"):
                pass

        with mock.patch("esrally.utils.net.download", side_effect=fake_download) as mock_dl:
            table.try_download_from_corpus_location("http://example.com/corpora/")

        mock_dl.assert_called_once_with(
            "http://example.com/corpora/docs.json.offset",
            str(offset_file),
        )


class TestFileOffsetTableMatchesDataFile:
    """
    ``matches_data_file`` is meant for offset tables Rally did not build itself. The tests use a small interval between
    entries so that no huge data files are needed; the verification does not depend on the interval.
    """

    @staticmethod
    def _offsets(data: bytes, every: int) -> str:
        """Builds the content of an offset table the same way ``prepare_file_offset_table`` does, only with a different interval."""
        entries = []
        position = 0
        for line_number, line in enumerate(data.splitlines(keepends=True), start=1):
            position += len(line)
            if line_number % every == 0:
                entries.append(f"{line_number};{position}")
        return "".join(f"{e}\n" for e in entries)

    @staticmethod
    def _table(tmp_path, data: bytes, offsets: str):
        data_file = tmp_path / "docs.json"
        data_file.write_bytes(data)
        offset_file = tmp_path / "docs.json.offset"
        offset_file.write_text(offsets)
        return io.FileOffsetTable(str(data_file), str(offset_file), "rt")

    @staticmethod
    def _lines(count: int) -> bytes:
        return "".join(f"line{i}\n" for i in range(count)).encode()

    def test_accepts_matching_table(self, tmp_path):
        data = self._lines(10)
        table = self._table(tmp_path, data, self._offsets(data, every=3))
        assert table.matches_data_file(expected_lines=10) is True

    def test_accepts_matching_table_without_expected_lines(self, tmp_path):
        data = self._lines(10)
        table = self._table(tmp_path, data, self._offsets(data, every=3))
        assert table.matches_data_file() is True

    def test_accepts_last_entry_at_end_of_data_file(self, tmp_path):
        data = self._lines(10)
        table = self._table(tmp_path, data, self._offsets(data, every=5))
        assert table.matches_data_file(expected_lines=10) is True

    def test_accepts_data_file_without_trailing_newline(self, tmp_path):
        data = self._lines(10).rstrip(b"\n")
        table = self._table(tmp_path, data, self._offsets(data, every=3))
        assert table.matches_data_file(expected_lines=10) is True

    def test_accepts_all_line_terminators_that_text_mode_recognizes(self, tmp_path):
        # The table is built by reading the data file in text mode, which treats "\r" and "\r\n" as line terminators too.
        data = b"a\r\nb\rc\nd\r\ne\rf\ng\r\nh\ri\n"
        table = self._table(tmp_path, data, self._offsets(data, every=2))
        assert table.matches_data_file(expected_lines=9) is True

    def test_rejects_more_lines_than_expected(self, tmp_path):
        data = self._lines(10)
        table = self._table(tmp_path, data, self._offsets(data, every=3))
        assert table.matches_data_file(expected_lines=9) is False

    def test_rejects_fewer_lines_than_expected(self, tmp_path):
        data = self._lines(10)
        table = self._table(tmp_path, data, self._offsets(data, every=3))
        assert table.matches_data_file(expected_lines=11) is False

    def test_rejects_data_file_with_appended_lines(self, tmp_path):
        data = self._lines(10)
        offsets = self._offsets(data, every=3)
        table = self._table(tmp_path, data + b"extra\n", offsets)
        assert table.matches_data_file(expected_lines=10) is False

    def test_rejects_truncated_data_file(self, tmp_path):
        data = self._lines(10)
        offsets = self._offsets(data, every=3)
        table = self._table(tmp_path, data[: len(data) // 2], offsets)
        assert table.matches_data_file(expected_lines=10) is False

    @pytest.mark.parametrize("replacement", [b"lin0\n", b"line0x\n"])
    def test_rejects_misaligned_entries_even_if_line_count_matches(self, tmp_path, replacement):
        # Changing the length of the first line shifts every offset but not the number of lines. If the offsets end up
        # inside a line, counting from the last offset still finds the expected number of lines (a partial line counts
        # as a line), so the alignment of the offsets needs to be verified.
        data = self._lines(10)
        offsets = self._offsets(data, every=3)
        changed = data.replace(b"line0\n", replacement, 1)
        table = self._table(tmp_path, changed, offsets)
        assert table.matches_data_file(expected_lines=10) is False

    def test_rejects_misaligned_entry_that_is_not_the_last(self, tmp_path):
        # Line 2 gets one byte longer and line 3 one byte shorter, so the first entry (after line 2) is shifted but the
        # following entries and the total size are not.
        data = self._lines(10)
        offsets = self._offsets(data, every=3)
        changed = data.replace(b"line2\n", b"line2x\n", 1).replace(b"line3\n", b"lin3\n", 1)
        assert len(changed) == len(data)
        table = self._table(tmp_path, changed, offsets)
        assert table.matches_data_file(expected_lines=10) is False

    def test_rejects_offset_beyond_end_of_data_file(self, tmp_path):
        table = self._table(tmp_path, self._lines(10), "3;1000\n")
        assert table.matches_data_file() is False

    def test_rejects_offset_too_small_for_its_line_number(self, tmp_path):
        table = self._table(tmp_path, self._lines(10), "3;2\n")
        assert table.matches_data_file() is False

    def test_rejects_line_zero_with_non_zero_offset(self, tmp_path):
        table = self._table(tmp_path, self._lines(10), "0;6\n")
        assert table.matches_data_file() is False

    def test_rejects_non_zero_line_with_zero_offset(self, tmp_path):
        table = self._table(tmp_path, self._lines(10), "3;0\n")
        assert table.matches_data_file() is False

    def test_rejects_entries_that_do_not_increase(self, tmp_path):
        data = self._lines(10)
        entries = self._offsets(data, every=3).splitlines()
        table = self._table(tmp_path, data, "\n".join([entries[1], entries[0]]) + "\n")
        assert table.matches_data_file() is False

    def test_rejects_empty_table(self, tmp_path):
        table = self._table(tmp_path, self._lines(10), "")
        assert table.matches_data_file() is False

    def test_rejects_malformed_table(self, tmp_path):
        table = self._table(tmp_path, self._lines(10), "3;a\n")
        assert table.matches_data_file() is False

    def test_rejects_missing_data_file(self, tmp_path):
        data = self._lines(10)
        table = self._table(tmp_path, data, self._offsets(data, every=3))
        os.remove(table.data_file_path)
        assert table.matches_data_file(expected_lines=10) is False

    def test_logs_reason_for_mismatch(self, tmp_path, caplog):
        data = self._lines(10)
        table = self._table(tmp_path, data, self._offsets(data, every=3))
        with caplog.at_level("WARNING", logger="esrally.utils.io"):
            assert table.matches_data_file(expected_lines=11) is False
        assert "expected 11 lines but found 10" in caplog.text


class TestPrepareFileOffsetTable:
    def _write_data_file(self, tmp_path, lines=100):
        data_file = tmp_path / "docs.json"
        data_file.write_text("\n".join(f"line{i}" for i in range(lines)) + "\n")
        return str(data_file)

    def _offset_table_content(self, data_file_path):
        """The offset table Rally would build for the data file."""
        assert io.prepare_file_offset_table(data_file_path, None) is not None
        offset_file_path = f"{data_file_path}.offset"
        with open(offset_file_path) as f:
            content = f.read()
        os.remove(offset_file_path)
        return content

    @staticmethod
    def _fake_download(data_file_path, content):
        def fake_download(url, dest, **kwargs):
            with open(dest, "w") as f:
                f.write(content)
            data_mtime = os.path.getmtime(data_file_path)
            os.utime(dest, (data_mtime + 1, data_mtime + 1))

        return fake_download

    def test_downloads_and_uses_valid_offset_file(self, tmp_path):
        data_file_path = self._write_data_file(tmp_path, lines=120_000)
        offset_file_path = f"{data_file_path}.offset"
        valid_offset_content = self._offset_table_content(data_file_path)

        with mock.patch("esrally.utils.net.download", side_effect=self._fake_download(data_file_path, valid_offset_content)):
            result = io.prepare_file_offset_table(data_file_path, "http://example.com/corpora", expected_lines=120_000)

        assert result is None
        with open(offset_file_path) as f:
            assert f.read() == valid_offset_content

    def test_rebuilds_downloaded_offset_file_with_unexpected_line_count(self, tmp_path):
        data_file_path = self._write_data_file(tmp_path, lines=120_000)
        offset_file_path = f"{data_file_path}.offset"
        valid_offset_content = self._offset_table_content(data_file_path)

        with mock.patch("esrally.utils.net.download", side_effect=self._fake_download(data_file_path, valid_offset_content)):
            result = io.prepare_file_offset_table(data_file_path, "http://example.com/corpora", expected_lines=130_000)

        # the offset file was rebuilt, which also reports the actual number of lines
        assert result == 120_000
        with open(offset_file_path) as f:
            assert f.read() == valid_offset_content

    def test_rebuilds_downloaded_offset_file_for_changed_data_file(self, tmp_path):
        data_file_path = self._write_data_file(tmp_path, lines=120_000)
        offset_file_path = f"{data_file_path}.offset"
        stale_offset_content = self._offset_table_content(data_file_path)
        # Same number of lines, but the first line is shorter so all offsets of the published table point one byte into a line.
        with open(data_file_path) as f:
            changed = f.read().replace("line0\n", "lin0\n", 1)
        with open(data_file_path, "w") as f:
            f.write(changed)

        with mock.patch("esrally.utils.net.download", side_effect=self._fake_download(data_file_path, stale_offset_content)):
            # without an expected line count only the alignment of the offsets is verified, which is enough here
            result = io.prepare_file_offset_table(data_file_path, "http://example.com/corpora")

        assert result == 120_000
        with open(offset_file_path) as f:
            assert f.read() != stale_offset_content

    def test_does_not_verify_offset_file_that_already_exists_locally(self, tmp_path):
        # The cached table was either built locally or verified when it was downloaded.
        data_file_path = self._write_data_file(tmp_path)
        offset_file_path = f"{data_file_path}.offset"
        with open(offset_file_path, "w") as f:
            f.write("50000;999999\n")
        data_mtime = os.path.getmtime(data_file_path)
        os.utime(offset_file_path, (data_mtime + 1, data_mtime + 1))

        with mock.patch("esrally.utils.net.download") as mock_dl:
            result = io.prepare_file_offset_table(data_file_path, "http://example.com/corpora", expected_lines=100)

        mock_dl.assert_not_called()
        assert result is None

    def test_falls_back_to_local_when_download_fails(self, tmp_path):
        data_file_path = self._write_data_file(tmp_path)

        with mock.patch("esrally.utils.net.download", side_effect=Exception("404 Not Found")):
            result = io.prepare_file_offset_table(data_file_path, "http://example.com/corpora")

        assert result == 100

    def test_falls_back_to_local_when_downloaded_file_is_invalid(self, tmp_path):
        data_file_path = self._write_data_file(tmp_path)
        offset_file_path = f"{data_file_path}.offset"

        def fake_download_invalid(url, dest, **kwargs):
            with open(dest, "w") as f:
                f.write("this is not valid offset content\n")
            data_mtime = os.path.getmtime(data_file_path)
            os.utime(dest, (data_mtime + 1, data_mtime + 1))

        with mock.patch("esrally.utils.net.download", side_effect=fake_download_invalid):
            result = io.prepare_file_offset_table(data_file_path, "http://example.com/corpora")

        assert result == 100
        assert os.path.exists(offset_file_path)

    def test_logs_warning_when_downloaded_file_is_invalid(self, tmp_path, caplog):
        data_file_path = self._write_data_file(tmp_path)

        with mock.patch(
            "esrally.utils.net.download", side_effect=self._fake_download(data_file_path, "this is not valid offset content\n")
        ):
            with caplog.at_level("WARNING", logger="esrally.utils.io"):
                io.prepare_file_offset_table(data_file_path, "http://example.com/corpora")

        assert "Downloaded offset file" in caplog.text
        assert f"{data_file_path}.offset" in caplog.text
        assert "Creating it locally" in caplog.text

    def test_logs_warning_when_downloaded_file_does_not_match_data_file(self, tmp_path, caplog):
        data_file_path = self._write_data_file(tmp_path, lines=120_000)
        valid_offset_content = self._offset_table_content(data_file_path)

        with mock.patch("esrally.utils.net.download", side_effect=self._fake_download(data_file_path, valid_offset_content)):
            with caplog.at_level("WARNING", logger="esrally.utils.io"):
                io.prepare_file_offset_table(data_file_path, "http://example.com/corpora", expected_lines=130_000)

        assert "does not match data file" in caplog.text
        assert "expected 130000 lines but found 120000" in caplog.text

    def test_does_not_log_warning_when_downloaded_file_matches(self, tmp_path, caplog):
        data_file_path = self._write_data_file(tmp_path, lines=120_000)
        valid_offset_content = self._offset_table_content(data_file_path)

        with mock.patch("esrally.utils.net.download", side_effect=self._fake_download(data_file_path, valid_offset_content)):
            with caplog.at_level("WARNING", logger="esrally.utils.io"):
                io.prepare_file_offset_table(data_file_path, "http://example.com/corpora", expected_lines=120_000)

        assert caplog.text == ""

    def test_skips_download_when_no_base_url(self, tmp_path):
        data_file_path = self._write_data_file(tmp_path)

        with mock.patch("esrally.utils.net.download") as mock_dl:
            result = io.prepare_file_offset_table(data_file_path, None)

        mock_dl.assert_not_called()
        assert result == 100

    def test_returns_none_when_valid_offset_already_exists(self, tmp_path):
        data_file_path = self._write_data_file(tmp_path)
        offset_file_path = f"{data_file_path}.offset"
        with open(offset_file_path, "w") as f:
            f.write("0;0\n50000;1234\n")
        data_mtime = os.path.getmtime(data_file_path)
        os.utime(offset_file_path, (data_mtime + 1, data_mtime + 1))

        with mock.patch("esrally.utils.net.download") as mock_dl:
            result = io.prepare_file_offset_table(data_file_path, "http://example.com/corpora")

        mock_dl.assert_not_called()
        assert result is None


class TestOtlpProtobufFile:  # pylint: disable=too-many-public-methods
    """Tests for OTLP JSON → length-prefixed binary protobuf conversion + read-back."""

    SAMPLE_OTLP_JSON_LINE = (
        '{"resourceMetrics":[{"resource":{"attributes":[{"key":"host.name","value":{"stringValue":"host-0"}}]},'
        '"scopeMetrics":[{"scope":{"name":"hostmetrics"},"metrics":['
        '{"name":"system.cpu.utilization","gauge":{"dataPoints":['
        '{"timeUnixNano":"1700000000000000000","asDouble":0.42,'
        '"attributes":[{"key":"cpu","value":{"stringValue":"0"}}]}]}}]}]}]}'
    )

    def _write_json_lines(self, tmp_path, lines):
        json_path = tmp_path / "metrics.otlp.json"
        json_path.write_text("\n".join(lines) + "\n")
        return str(json_path)

    def test_for_source_file_derives_pb_path(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE])
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        assert pb.source_json_path == json_path
        assert pb.pb_path == json_path + ".pb"
        assert pb.offset_path == json_path + ".pb.offset"

    def test_exists_false_when_pb_missing(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE])
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        assert pb.exists() is False

    def test_exists_false_when_pb_empty(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE])
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        with open(pb.pb_path, "wb"):
            pass
        assert pb.exists() is False

    def test_is_valid_rejects_pb_older_than_source(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE])
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        # write a non-empty .pb but with an older mtime than the source
        with open(pb.pb_path, "wb") as f:
            f.write(b"\x00\x00\x00\x01x")
        json_mtime = os.path.getmtime(json_path)
        os.utime(pb.pb_path, (json_mtime - 10, json_mtime - 10))
        assert pb.is_valid() is False

    def test_create_then_read_round_trip(self, tmp_path):
        # write 3 identical lines so we get 3 distinct records back
        lines = [self.SAMPLE_OTLP_JSON_LINE] * 3
        json_path = self._write_json_lines(tmp_path, lines)
        pb = io.OtlpProtobufFile.for_source_file(json_path)

        record_count = pb.create(signal="metrics")

        assert record_count == 3
        assert pb.is_valid() is True
        # the offset index is built by count_records(), not by create()
        assert not os.path.exists(pb.pb_path + ".offset")
        # no .count file (we rely on the track's document-count)
        assert not os.path.exists(pb.pb_path + ".count")

        records = list(pb.read_records(0, None))
        assert len(records) == 3
        # every record should round-trip identically
        assert all(len(r) > 0 for r in records)
        assert records[0] == records[1] == records[2]

    def test_create_blank_lines_are_skipped(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, ["", self.SAMPLE_OTLP_JSON_LINE, "", self.SAMPLE_OTLP_JSON_LINE, ""])
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        assert pb.create(signal="metrics") == 2

    def test_create_removes_stale_offset_index(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE])
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        with open(pb.pb_path + ".offset", "w") as f:
            f.write("0;0\n1000;12345\n")

        pb.create(signal="metrics")

        assert not os.path.exists(pb.pb_path + ".offset")

    def test_remove_deletes_pb_and_offset(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE])
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        pb.create(signal="metrics")
        pb.count_records()

        pb.remove()

        assert not os.path.exists(pb.pb_path)
        assert not os.path.exists(pb.pb_path + ".offset")
        assert os.path.exists(json_path)

    def test_remove_tolerates_missing_files(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE])
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        with open(pb.pb_path, "wb") as f:
            f.write(b"\x00\x00\x00\x01x")

        pb.remove()
        pb.remove()

        assert not os.path.exists(pb.pb_path)

    @pytest.mark.parametrize("gzip_records", [False, True])
    def test_create_with_single_worker_matches_multi_worker(self, tmp_path, gzip_records):
        # source must span multiple batches to exercise parallel collection ordering
        lines = [self.SAMPLE_OTLP_JSON_LINE] * (50 * 2 + 17)
        seq_dir = tmp_path / "seq"
        par_dir = tmp_path / "par"
        seq_dir.mkdir()
        par_dir.mkdir()
        json_path_seq = self._write_json_lines(seq_dir, lines)
        json_path_par = self._write_json_lines(par_dir, lines)

        pb_seq = io.OtlpProtobufFile.for_source_file(json_path_seq, gzip_records=gzip_records)
        pb_par = io.OtlpProtobufFile.for_source_file(json_path_par, gzip_records=gzip_records)

        with mock.patch.object(io.OtlpProtobufFile, "_BATCH_BYTES", len(self.SAMPLE_OTLP_JSON_LINE) * 50):
            assert pb_seq.create(signal="metrics", workers=1) == len(lines)
            assert pb_par.create(signal="metrics", workers=4) == len(lines)

        # byte-for-byte identical output regardless of worker count → ordering is preserved
        with open(pb_seq.pb_path, "rb") as f1, open(pb_par.pb_path, "rb") as f2:
            assert f1.read() == f2.read()

    def test_for_source_file_picks_pbgz_extension_when_gzip(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE])
        pb_raw = io.OtlpProtobufFile.for_source_file(json_path, gzip_records=False)
        pb_gz = io.OtlpProtobufFile.for_source_file(json_path, gzip_records=True)
        assert pb_raw.pb_path == json_path + ".pb"
        assert pb_gz.pb_path == json_path + ".pbgz"
        assert pb_raw.gzip_records is False
        assert pb_gz.gzip_records is True

    def test_create_with_gzip_records_writes_gzipped_payloads(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE] * 3)
        pb = io.OtlpProtobufFile.for_source_file(json_path, gzip_records=True)
        assert pb.create(signal="metrics") == 3

        # the file is at .pbgz (not .pb)
        assert os.path.exists(pb.pb_path)
        assert pb.pb_path.endswith(".pbgz")

        # each record yielded by read_records is a valid gzip stream (gzip magic 0x1f8b)
        records = list(pb.read_records(0, None))
        assert len(records) == 3
        for rec in records:
            assert rec[:2] == b"\x1f\x8b", "expected gzip magic bytes"
            # round-trip: gunzip recovers the original protobuf payload
            decompressed = gzip.decompress(rec)
            assert len(decompressed) > 0

    def test_create_gzip_and_raw_produce_different_files(self, tmp_path):
        seq_dir = tmp_path / "raw"
        gz_dir = tmp_path / "gz"
        seq_dir.mkdir()
        gz_dir.mkdir()
        json_raw = self._write_json_lines(seq_dir, [self.SAMPLE_OTLP_JSON_LINE] * 5)
        json_gz = self._write_json_lines(gz_dir, [self.SAMPLE_OTLP_JSON_LINE] * 5)

        pb_raw = io.OtlpProtobufFile.for_source_file(json_raw, gzip_records=False)
        pb_gz = io.OtlpProtobufFile.for_source_file(json_gz, gzip_records=True)
        pb_raw.create(signal="metrics")
        pb_gz.create(signal="metrics")

        # the two files diverge — different extensions, different on-disk content
        assert pb_raw.pb_path != pb_gz.pb_path
        with open(pb_raw.pb_path, "rb") as f1, open(pb_gz.pb_path, "rb") as f2:
            assert f1.read() != f2.read()
        # (Size comparison: for a realistic 1 MB OTLP record, .pbgz is ~3× smaller than .pb. For
        # the tiny test record gzip overhead dominates, so we don't assert size here.)

    def test_count_records_returns_none_when_pb_missing(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE])
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        assert pb.count_records() is None

    def test_count_records_overwrites_stale_offset_index(self, tmp_path):
        interval = io.OtlpProtobufFile.OFFSET_SAMPLING_INTERVAL
        lines = [self.SAMPLE_OTLP_JSON_LINE] * (interval + 17)
        json_path = self._write_json_lines(tmp_path, lines)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        pb.create(signal="metrics")
        with open(pb.pb_path + ".offset", "w") as f:
            f.write(f"0;0\n{interval};1\n")

        assert pb.count_records() == len(lines)
        with open(pb.pb_path + ".offset") as f:
            entries = [tuple(int(v) for v in line.strip().split(";")) for line in f]
        assert [r for r, _ in entries] == [0, interval]
        assert entries[1][1] != 1

    def test_count_records_generates_offset_index(self, tmp_path):
        lines = [self.SAMPLE_OTLP_JSON_LINE] * (io.OtlpProtobufFile.OFFSET_SAMPLING_INTERVAL + 17)
        json_path = self._write_json_lines(tmp_path, lines)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        pb.create(signal="metrics")

        assert pb.count_records() == len(lines)
        assert os.path.exists(pb.pb_path + ".offset")
        assert not os.path.exists(pb.pb_path + ".offset.tmp")

        # confirm the generated offset file is valid: subsequent reads partition correctly
        records_via_offset = list(pb.read_records(io.OtlpProtobufFile.OFFSET_SAMPLING_INTERVAL, None))
        assert len(records_via_offset) == 17

    def test_count_records_offset_index_has_trailing_entry_at_interval_multiple(self, tmp_path):
        lines = [self.SAMPLE_OTLP_JSON_LINE] * io.OtlpProtobufFile.OFFSET_SAMPLING_INTERVAL
        json_path = self._write_json_lines(tmp_path, lines)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        pb.create(signal="metrics")

        assert pb.count_records() == len(lines)
        with open(pb.pb_path + ".offset") as f:
            entries = [tuple(int(v) for v in line.strip().split(";")) for line in f]
        assert entries == [(0, 0), (len(lines), os.path.getsize(pb.pb_path))]

    def test_count_records_removes_temp_file_on_failure(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE] * 3)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        pb.create(signal="metrics")

        with mock.patch("os.replace", side_effect=OSError("boom")):
            with pytest.raises(OSError):
                pb.count_records()

        assert not os.path.exists(pb.pb_path + ".offset")
        assert not os.path.exists(pb.pb_path + ".offset.tmp")

    def _create_truncated(self, tmp_path, truncation):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE] * 3)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        pb.create(signal="metrics")
        if truncation == "header":
            with open(pb.pb_path, "ab") as f:
                f.write(b"\x00\x00")
        else:
            os.truncate(pb.pb_path, os.path.getsize(pb.pb_path) - 1)
        return pb

    @pytest.mark.parametrize("truncation", ["header", "payload"])
    def test_count_records_raises_on_truncated_file(self, tmp_path, truncation):
        pb = self._create_truncated(tmp_path, truncation)

        with pytest.raises(exceptions.DataError, match=f"Truncated record {truncation}"):
            pb.count_records()

        assert not os.path.exists(pb.pb_path + ".offset")
        assert not os.path.exists(pb.pb_path + ".offset.tmp")

    @pytest.mark.parametrize("truncation", ["header", "payload"])
    def test_read_records_raises_on_truncated_file(self, tmp_path, truncation):
        pb = self._create_truncated(tmp_path, truncation)

        with pytest.raises(exceptions.DataError, match=f"Truncated record {truncation}"):
            list(pb.read_records(0, None))

    @pytest.mark.parametrize("truncation", ["header", "payload"])
    def test_read_records_raises_on_truncated_file_while_skipping(self, tmp_path, truncation):
        pb = self._create_truncated(tmp_path, truncation)

        with pytest.raises(exceptions.DataError, match=f"Truncated record {truncation}"):
            list(pb.read_records(4, None))

    def test_read_records_reads_up_to_truncated_record(self, tmp_path):
        pb = self._create_truncated(tmp_path, "payload")

        assert len(list(pb.read_records(0, 2))) == 2

    def test_read_records_respects_partition_range(self, tmp_path):
        lines = [self.SAMPLE_OTLP_JSON_LINE] * 8
        json_path = self._write_json_lines(tmp_path, lines)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        pb.create(signal="metrics")

        # 4 partitions across 8 records
        slice0 = list(pb.read_records(0, 2))
        slice1 = list(pb.read_records(2, 4))
        slice2 = list(pb.read_records(4, 6))
        slice3 = list(pb.read_records(6, 8))
        assert [len(s) for s in (slice0, slice1, slice2, slice3)] == [2, 2, 2, 2]
        # rejoined slices should equal the full read
        full = list(pb.read_records(0, None))
        assert slice0 + slice1 + slice2 + slice3 == full

    def test_read_records_handles_start_past_end(self, tmp_path):
        lines = [self.SAMPLE_OTLP_JSON_LINE] * 3
        json_path = self._write_json_lines(tmp_path, lines)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        pb.create(signal="metrics")
        # seeking past the end returns no records (does not error)
        assert list(pb.read_records(100, 200)) == []

    def test_read_records_falls_back_without_offset_index(self, tmp_path):
        lines = [self.SAMPLE_OTLP_JSON_LINE] * 5
        json_path = self._write_json_lines(tmp_path, lines)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        pb.create(signal="metrics")

        # no offset index — read should still work by scanning from the start
        records = list(pb.read_records(2, 4))
        assert len(records) == 2

    def _create_and_capture_worker_count(self, tmp_path, workers=None):
        json_path = self._write_json_lines(tmp_path, [self.SAMPLE_OTLP_JSON_LINE] * 2)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        with mock.patch(
            "concurrent.futures.ProcessPoolExecutor",
            side_effect=lambda max_workers, **_: concurrent.futures.ThreadPoolExecutor(max_workers=max_workers),
        ) as pool_mock:
            assert pb.create(signal="metrics", workers=workers) == 2
        pool_mock.assert_called_once()
        return pool_mock.call_args.kwargs["max_workers"]

    def test_create_uses_workers_from_env(self, tmp_path):
        with mock.patch.dict(os.environ, {"RALLY_OTLP_CONVERSION_WORKERS": "12"}):
            assert self._create_and_capture_worker_count(tmp_path) == 12

    def test_create_ignores_invalid_workers_env(self, tmp_path):
        with mock.patch.dict(os.environ, {"RALLY_OTLP_CONVERSION_WORKERS": "not-a-number"}):
            assert self._create_and_capture_worker_count(tmp_path) == (os.cpu_count() or 1)

    def test_create_ignores_zero_workers_env(self, tmp_path):
        with mock.patch.dict(os.environ, {"RALLY_OTLP_CONVERSION_WORKERS": "0"}):
            assert self._create_and_capture_worker_count(tmp_path) == (os.cpu_count() or 1)

    def test_create_explicit_workers_override_env(self, tmp_path):
        with mock.patch.dict(os.environ, {"RALLY_OTLP_CONVERSION_WORKERS": "12"}):
            assert self._create_and_capture_worker_count(tmp_path, workers=2) == 2

    def test_iter_line_batches_groups_by_bytes(self, tmp_path):
        json_path = self._write_json_lines(tmp_path, ["a" * 4, "", "b" * 4, "c" * 25, "d" * 3, "  ", "e" * 3, "f" * 3])
        pb = io.OtlpProtobufFile.for_source_file(json_path)

        batches = list(pb._iter_line_batches(8))

        # blank lines are kept as "" so line numbers stay exact; an oversized line forms its own batch; the remainder is flushed
        assert batches == [(1, ["a" * 4, "", "b" * 4]), (4, ["c" * 25]), (5, ["d" * 3, "", "e" * 3, "f" * 3])]

    @pytest.mark.parametrize(
        "bad_line, reason",
        [
            ('{"resourceMetrics": [', "Failed to load JSON"),
            ('{"unknownField": 1}', 'has no field named "unknownField"'),
            ('{"resourceMetrics": [{"scopeMetrics": [{"metrics": [{"name": 42}]}]}]}', "Failed to parse name field"),
        ],
    )
    def test_convert_lines_batch_raises_data_error_on_invalid_line(self, bad_line, reason):
        lines = [self.SAMPLE_OTLP_JSON_LINE, "", bad_line]

        with pytest.raises(exceptions.DataError, match=reason) as exc:
            io._convert_lines_batch(("/data/metrics.otlp.json", 10, lines, False, "metrics"))

        assert "line [12] of [/data/metrics.otlp.json]" in exc.value.message
        assert "ExportMetricsServiceRequest" in exc.value.message

    def test_convert_lines_batch_skips_blank_lines(self):
        _, record_count = io._convert_lines_batch(("/data/metrics.otlp.json", 1, ["", self.SAMPLE_OTLP_JSON_LINE, ""], False, "metrics"))

        assert record_count == 1

    def test_convert_lines_batch_gzip_is_deterministic(self):
        args = ("/data/metrics.otlp.json", 1, [self.SAMPLE_OTLP_JSON_LINE] * 3, True, "metrics")

        # a different wall clock per run would leak into the gzip header if mtime were not pinned
        with mock.patch("time.time", return_value=1_000_000_000):
            first, _ = io._convert_lines_batch(args)
        with mock.patch("time.time", return_value=2_000_000_000):
            second, _ = io._convert_lines_batch(args)

        assert first == second

    def test_create_raises_data_error_with_source_line_number(self, tmp_path):
        lines = [self.SAMPLE_OTLP_JSON_LINE] * 5 + ["", '{"unknownField": 1}'] + [self.SAMPLE_OTLP_JSON_LINE] * 5
        json_path = self._write_json_lines(tmp_path, lines)
        pb = io.OtlpProtobufFile.for_source_file(json_path)

        # several batches so the failing line is not in the first one
        with mock.patch.object(io.OtlpProtobufFile, "_BATCH_BYTES", len(self.SAMPLE_OTLP_JSON_LINE) * 2):
            with pytest.raises(exceptions.DataError, match=rf"line \[7\] of \[{re.escape(json_path)}\]"):
                pb.create(signal="metrics", workers=2)

        assert not os.path.exists(pb.pb_path)
        assert not os.path.exists(pb.offset_path)
        assert os.path.exists(json_path)

    def test_create_cancels_pending_batches_on_parse_error(self, tmp_path):
        lines = ['{"unknownField": 1}'] + [self.SAMPLE_OTLP_JSON_LINE] * 10
        json_path = self._write_json_lines(tmp_path, lines)
        pb = io.OtlpProtobufFile.for_source_file(json_path)
        original_shutdown = concurrent.futures.ThreadPoolExecutor.shutdown

        with (
            mock.patch.object(io.OtlpProtobufFile, "_BATCH_BYTES", len(self.SAMPLE_OTLP_JSON_LINE)),
            mock.patch(
                "concurrent.futures.ProcessPoolExecutor",
                side_effect=lambda max_workers, **_: concurrent.futures.ThreadPoolExecutor(max_workers=max_workers),
            ),
            mock.patch.object(concurrent.futures.ThreadPoolExecutor, "shutdown", autospec=True, side_effect=original_shutdown) as shutdown,
        ):
            with pytest.raises(exceptions.DataError, match=r"line \[1\]"):
                pb.create(signal="metrics", workers=1)

        assert any(c.kwargs.get("cancel_futures") for c in shutdown.call_args_list)
        assert not os.path.exists(pb.pb_path)
