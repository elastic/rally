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

import difflib
import json
import re

from esrally import exceptions
from esrally.utils import io

# detect (very simplistically) json that starts with an empty array or array of strings
RE_JSON_ARRAY_START = re.compile(r'^(\s*\[\s*\])|(\s*\[\s*".*)')


def csv_to_list(csv):
    if csv is None:
        return None
    if io.has_extension(csv, ".json"):
        with open(io.normalize_path(csv), encoding="utf-8") as f:
            content = f.read()
            if not RE_JSON_ARRAY_START.match(content):
                raise ValueError(f"csv args only support arrays in json but you supplied [{csv}]")
            return json.loads(content)
    elif RE_JSON_ARRAY_START.match(csv):
        return json.loads(csv)
    elif len(csv.strip()) == 0:
        return []
    else:
        return [e.strip() for e in csv.split(",")]


def to_bool(v):
    if v is None:
        return None
    elif v.lower() == "false":
        return False
    elif v.lower() == "true":
        return True
    else:
        raise ValueError("Could not convert value '%s'" % v)


def to_none(v):
    if v is None:
        return None
    elif v.lower() == "none":
        return None
    else:
        raise ValueError("Could not convert value '%s'" % v)


def kv_to_map(kvs):
    def convert(v):
        # string (specified explicitly)
        if v.startswith("'"):
            return v[1:-1]

        # int
        try:
            return int(v)
        except ValueError:
            pass

        # float
        try:
            return float(v)
        except ValueError:
            pass

        # boolean
        try:
            return to_bool(v)
        except ValueError:
            pass

        try:
            return to_none(v)
        except ValueError:
            pass

        # treat it as string by default
        return v

    result = {}
    for kv in kvs:
        k, v = kv.split(":")
        # key is always considered a string, value needs to be converted
        result[k.strip()] = convert(v.strip())
    return result


def to_dict(arg, default_parser=kv_to_map):
    if io.has_extension(arg, ".json"):
        with open(io.normalize_path(arg), encoding="utf-8") as f:
            return json.load(f)
    try:
        return json.loads(arg)
    except json.decoder.JSONDecodeError:
        return default_parser(csv_to_list(arg))


def bulleted_list_of(src_list):
    return [f"- {param}" for param in src_list]


def double_quoted_list_of(src_list):
    return [f'"{param}"' for param in src_list]


def make_list_of_close_matches(word_list, all_possibilities):
    """
    Returns list of closest matches for `word_list` from `all_possibilities`.
    e.g. [num_of-shards] will return [num_of_shards] when all_possibilities=["num_of_shards", "num_of_replicas"]

    :param word_list: A list of strings that we want to find closest matches for.
    :param all_possibilities: List of strings that the algorithm will calculate the closest match from.
    :return:
    """
    close_matches = []
    for param in word_list:
        matched_word = difflib.get_close_matches(param, all_possibilities, n=1)
        if matched_word:
            close_matches.append(matched_word[0])

    return close_matches


class ConnectOptions:
    """
    Base Class to help either parsing --target-hosts or --client-options
    """

    def __getitem__(self, key):
        """
        Race expects the cfg object to be subscriptable
        Just return 'default'
        """
        return self.default_or_first

    @property
    def default_or_first(self):
        """Return the 'default' entry, or the first entry if there is no 'default' key."""
        return self.parsed_options.get("default") or next(iter(self.parsed_options.values()))

    @property
    def all_options(self):
        """Return a dict with all parsed options"""
        return self.parsed_options


class TargetHosts(ConnectOptions):
    DEFAULT = "default"

    def __init__(self, argvalue):
        self.argname = "--target-hosts"
        self.argvalue = argvalue
        self.parsed_options = []

        self.parse_options()

    @classmethod
    def _normalize_hosts(cls, hosts):
        # pylint: disable=import-outside-toplevel
        from urllib.parse import unquote, urlparse

        string_types = str, bytes
        # if hosts are empty, just defer to defaults down the line
        if hosts is None:
            return [{}]

        # passed in just one string
        if isinstance(hosts, string_types):
            hosts = [hosts]

        out = []
        # normalize hosts to dicts
        for host in hosts:
            if isinstance(host, string_types):
                if "://" not in host:
                    host = "//%s" % host

                parsed_url = urlparse(host)
                h = {"host": parsed_url.hostname}

                if parsed_url.port:
                    h["port"] = parsed_url.port

                if parsed_url.scheme == "https":
                    h["port"] = parsed_url.port or 443
                    h["use_ssl"] = True

                if parsed_url.username or parsed_url.password:
                    h["http_auth"] = "%s:%s" % (
                        unquote(parsed_url.username),
                        unquote(parsed_url.password),
                    )

                if parsed_url.path and parsed_url.path != "/":
                    h["url_prefix"] = parsed_url.path

                out.append(h)
            else:
                out.append(host)
        return out

    def parse_options(self):
        def normalize_to_dict(arg):
            """
            Return parsed comma separated host string as dict with "default" key.
            This is needed to support backwards compatible --target-hosts for single clusters that are not
            defined as a json string or file.
            """
            return {TargetHosts.DEFAULT: self._normalize_hosts(arg)}

        parsed_options = to_dict(self.argvalue, default_parser=normalize_to_dict)
        p_opts_copy = parsed_options.copy()
        for cluster_name, nodes in p_opts_copy.items():
            parsed_options[cluster_name] = self._normalize_hosts(nodes)

        self.parsed_options = parsed_options

    @property
    def all_hosts(self):
        """Return a dict with all parsed options"""
        return self.all_options


# Credential keys. When telemetry options set any of these, they replace benchmark credentials
# so a telemetry client does not send both authentication schemes.
_AUTH_CLIENT_OPTION_KEYS = ("api_key", "basic_auth_user", "basic_auth_password")


def merge_telemetry_client_options(benchmark_options, telemetry_options):
    """Overlay per-cluster telemetry client options onto benchmark client options.

    TLS, timeouts, and other non-auth settings are inherited from ``benchmark_options``.
    Auth keys present in ``telemetry_options`` replace benchmark auth. ``create_api_key_per_client``
    is omitted because per-client API keys are created only for load-driver clients.

    :param benchmark_options: Cluster name to client option dict, from ``--client-options``.
    :param telemetry_options: Cluster name to override dict, from ``--telemetry-client-options``.
    :return: Cluster name to merged client option dict for the telemetry client.
    """
    merged = {}
    for cluster_name, original in benchmark_options.items():
        overrides = telemetry_options.get(cluster_name, {})
        cluster_options = dict(original)
        if any(key in overrides for key in _AUTH_CLIENT_OPTION_KEYS):
            for key in _AUTH_CLIENT_OPTION_KEYS:
                cluster_options.pop(key, None)
        cluster_options.update(overrides)
        cluster_options.pop("create_api_key_per_client", None)
        merged[cluster_name] = cluster_options
    return merged


class ClientOptions(ConnectOptions):
    """
    Convert --client-options arg to a dict with one entry per cluster name.

    Client option defaults are added to every cluster's options, handling CSV and JSON.
    """

    DEFAULTS = {"timeout": 60}
    # Names of the Elasticsearch Python client for options that Rally exposes under another name, mapped to Rally's name.
    # They are rejected: with two names for one option, a default or an overlaid option (see
    # ``merge_telemetry_client_options``) under one name would end up next to the user's value under the other name.
    RENAMED = {"request_timeout": "timeout"}

    def __init__(self, argvalue, target_hosts=None, apply_defaults=True):
        """
        :param argvalue: The value of ``--client-options``. ``None`` if it has not been specified.
        :param target_hosts: The parsed ``--target-hosts``. When no client options are given, every cluster of the target
                             hosts gets the defaults.
        :param apply_defaults: Whether to add ``DEFAULTS`` to the options of every cluster. Options that are overlaid on
                               other client options (e.g. ``--telemetry-client-options``) must not set this, so that they
                               do not override what the user specified there.
        """
        self.argname = "--client-options"
        self.argvalue = argvalue
        self.target_hosts = target_hosts
        self.apply_defaults = apply_defaults
        self.parsed_options = []

        self.parse_options()

    @classmethod
    def defaults_as_string(cls):
        """Return the defaults in the comma-separated ``key:value`` format of ``--client-options``, e.g. for help texts."""
        return ",".join(f"{k}:{v}" for k, v in cls.DEFAULTS.items())

    def parse_options(self):
        if self.argvalue is None:
            cluster_names = self.target_hosts.all_hosts.keys() if self.target_hosts is not None else [TargetHosts.DEFAULT]
            parsed_options = {cluster_name: {} for cluster_name in cluster_names}
        else:
            # a non-JSON comma-separated string is for single cluster mode
            parsed_options = to_dict(self.argvalue, default_parser=lambda arg: {TargetHosts.DEFAULT: kv_to_map(arg)})

        for cluster_name, options in parsed_options.items():
            self._reject_renamed_options(cluster_name, options)
        if self.apply_defaults:
            parsed_options = {cluster_name: {**ClientOptions.DEFAULTS, **options} for cluster_name, options in parsed_options.items()}
        self.parsed_options = parsed_options

    @staticmethod
    def _reject_renamed_options(cluster_name, options):
        for client_name, rally_name in ClientOptions.RENAMED.items():
            if client_name in options:
                raise exceptions.SystemSetupError(
                    f"The client option [{client_name}] for cluster [{cluster_name}] is not supported. "
                    f"Please use [{rally_name}] instead."
                )

    @property
    def all_client_options(self):
        """Return a dict with all client options"""
        return self.all_options

    @property
    def uses_static_responses(self):
        return self.default_or_first.get("static_responses", False)

    def with_max_connections(self, max_connections):
        final_client_options = {}
        for cluster, original_opts in self.all_client_options.items():
            amended_opts = dict(original_opts)
            amended_opts["max_connections"] = max(256, amended_opts.get("max_connections", max_connections))
            final_client_options[cluster] = amended_opts
        return final_client_options
