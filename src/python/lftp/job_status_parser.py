# Copyright 2017, Inderpreet Singh, All rights reserved.

import os
import posixpath
import re
from collections import Counter, deque
from dataclasses import dataclass, field
from enum import Enum, auto
from typing import Deque, List
import logging

from common import AppError, native_poll
from common.redaction import redact_sensitive_text
from .job_status import LftpJobStatus
from .mirror_size import MirrorSize


class LftpJobStatusParserError(AppError):
    pass


class _LftpKnownOptionsMirrorHeaderError(ValueError):
    """A malformed known-option row cannot become authoritative membership."""


class LftpRunningRowProvenance(Enum):
    UNAVAILABLE = auto()
    UNAMBIGUOUS = auto()


@dataclass
class _MirrorSegments:
    """Match only the live ranges printed under one mirror child."""

    job: int
    name: str
    total: int
    first_end: int = 0
    previous_start: int | None = None

    def accept(self, job: int, header: str, detail: re.Match[str] | None) -> bool:
        bounds = re.fullmatch(r"\\chunk (\d{1,19})-(\d{1,19})", header)
        if (job != self.job or not bounds or not detail or detail["name"] != self.name
                or len(detail["position"]) > 19 or any(c in detail.groupdict().get("desc", "") for c in "[]\x1b")):
            return False
        start, end = int(bounds[1]), int(bounds[2])
        if not start <= int(detail["position"]) <= end < self.total:
            return False
        # LFTP prints the optional leading range first, ending at the
        # next range's start. Other live ranges follow in descending order
        # with inclusive ends. Finished ranges can disappear independently.
        if start == 0:
            if self.previous_start is not None or self.first_end or end == 0:
                return False
            self.first_end = end
        else:
            if start < self.first_end or (self.previous_start is not None and end >= self.previous_start):
                return False
            self.previous_start = start
        return True


@dataclass
class _MembershipParse:
    complete: bool = True
    unknown: bool = False
    terminal_controls: bool = False
    executing: str | None = None
    repeats: list[str] = field(default_factory=list)
    running_headers: list[str] = field(default_factory=list)
    queued_headers: list[str] = field(default_factory=list)
    mirror_children: dict[int, set[str]] = field(default_factory=dict)
    parallel_details: bool = True
    queue_endpoint: str | None = None
    queue_session: str | None = None
    directory_position: int | None = None
    parallel_reason: str | None = None

    def directory_reason(self, stage: str) -> str:
        # Only bounded layout categories and fixed parser labels enter diagnostics.
        queued = len(self.queued_headers)
        position = self.directory_position
        if position is None or position > queued:
            layout = "after_last"
        elif queued == 1:
            layout = "only"
        elif queued == 2:
            layout = "first_two" if position == 1 else "last_two"
        else:
            layout = "first_many" if position == 1 else "last_many" if position == queued else "middle_many"
        return f"title_queue_cd_{layout}_{stage}"

    def reject_parallel(self, reason: str) -> None:
        self.parallel_details = False
        # A later detail must not overwrite the first structural refusal.
        if self.parallel_reason is None:
            self.parallel_reason = reason

    def reject(self) -> None:
        self.complete = False
        self.unknown = True


redact_credentials = redact_sensitive_text


class LftpJobStatusParser:
    """
    Parses the output of lftp's "jobs -v" command into a LftpJobStatus
    """
    __WRONG_TYPE_FAILURE_PREFIXES = (
        "get: Access failed: Wrong type",
        "pget: Access failed: Wrong type",
        "pget-chunk: Access failed: Wrong type",
        "mirror: Access failed: Wrong type",
    )
    __PARSE_OUTCOMES = frozenset({
        "complete_success", "blank_empty", "partial_queue", "hard_error", "not_attempted",
    })

    # python doesn't support partial inline-modified flags, so we need
    # to capture all case-sensitive cases here
    __SIZE_UNITS_REGEX = ("b|B|"
                          "k|kb|kib|K|Kb|KB|KiB|Kib|"
                          "m|mb|mib|M|Mb|MB|MiB|Mib|"
                          "g|gb|gib|G|Gb|GB|GiB|Gib")
    # MIRROR totals use decimal bare units, with optional IEC suffixes.
    # Keep terabyte units out of the generic size grammar used by chunk and
    # speed parsing, whose established behavior remains binary through G.
    __MIRROR_SIZE_UNITS_REGEX = __SIZE_UNITS_REGEX + "|t|tb|tib|T|Tb|TB|TiB|Tib"
    __TIME_UNITS_REGEX = r"(?P<eta_d>\d*d)?(?P<eta_h>\d*h)?(?P<eta_m>\d*m)?(?P<eta_s>\d*s)?"

    __QUOTED_FILE_NAME_REGEX = r"`(?P<name>.*)'"
    __QUEUE_DONE_REGEX = r"^\[(?P<id>\d+)\]\sDone\s\(queue\s\(.+\)\)"
    __QUEUE_COMMAND_ECHO_REGEX = r"^queue\s+(?:mirror|pget|get)(?:\s|$)"
    __STATUS_COMMAND_ECHO_MARKER = "jobs -v"
    __STATUS_COMMAND_ECHO_BRACKETED_LINE_REGEX = re.compile(r"^\[\d+\]\s+jobs -v(?:\s+&)?$")
    __STATUS_COMMAND_ECHO_STRUCTURED_LINE_REGEX = re.compile(
        r"^(?:"
        r"\[\d+\]\s+(?:queue|pget|get|mirror|Done)\b|"
        r"(?:Now executing:|-)\s*\[\d+\]\s+(?:pget|get|mirror)\b|"
        r"\d+\.\s+(?:pget|get|mirror)\b|"
        r"(?:Queue is |Commands queued:|(?:sftp|ftp|ftps)://|"
        r"\\(?:mirror|chunk|transfer)\s+|`|Getting file list|cd\s|chmod\s|file:)"
        r")"
    )
    __STATUS_COMMAND_ECHO_TOKEN_REGEX = re.compile(r"(?<![\w/])jobs -v(?![\w/])")
    __MIRROR_HEADER_PREFIX_REGEX = re.compile(r"^\[(?P<id>\d+)\]\s+mirror\s+")
    __PGET_HEADER_PREFIX_REGEX = re.compile(r"^\[\d+\]\s+pget\s+")
    __PGET_TITLE_RATE_REGEX = re.compile(r"^ \d+(?:\.\d+)? (?:{})/s$".format(__SIZE_UNITS_REGEX))
    __MIRROR_QUEUE_HEADER_PREFIX_REGEX = re.compile(r"^(?P<id>\d+)\.\s+mirror\s+")
    __MIRROR_PROGRESS_SUFFIX_REGEX = re.compile(
        r"^\s+(?P<szlocal>\d+\.?\d*\s?(?:{msz})?)\/"
        r"(?P<szremote>\d+\.?\d*\s?(?:{msz})?)\s+"
        r"\((?P<pctlocal>\d+)%\)"
        r"(?:\s+(?P<speed>\d+\.?\d*\s?(?:{sz}))\/s)?\s*$".format(
            sz=__SIZE_UNITS_REGEX,
            msz=__MIRROR_SIZE_UNITS_REGEX,
        )
    )

    def __init__(self):
        self.logger = logging.getLogger("LftpJobStatusParser")
        # This is parser-owned diagnostic state for the most recent snapshot.
        # It carries only a fixed enum and never participates in parsing or
        # status authority.
        self.__last_parse_outcome = "not_attempted"

    def set_base_logger(self, base_logger: logging.Logger):
        self.logger = base_logger.getChild("LftpJobStatusParser")

    @property
    def last_parse_outcome(self) -> str:
        """Return the fixed outcome of the most recent parse attempt."""
        outcome = getattr(self, "_LftpJobStatusParser__last_parse_outcome", None)
        return (
            outcome if isinstance(outcome, str) and outcome in self.__PARSE_OUTCOMES
            else "not_attempted"
        )

    @staticmethod
    def _size_to_bytes(size: str) -> int:
        """
        Parse the size string and return number of bytes
        :param size:
        :return:
        """
        if size == "0":
            return 0
        m = re.compile(r"(?P<number>\d+\.?\d*)\s*(?P<units>{})?".format(LftpJobStatusParser.__SIZE_UNITS_REGEX))
        result = m.search(size)
        if not result:
            raise ValueError("String '{}' does not match the size pattern".format(size))
        number = float(result.group("number"))
        unit = (result.group("units") or "b")[0].lower()
        multipliers = {'b': 1, 'k': 1024, 'm': 1024*1024, 'g': 1024*1024*1024}
        if unit not in multipliers.keys():
            raise ValueError("Unrecognized unit {} in size string '{}'".format(unit, size))
        return int(number*multipliers[unit])

    @staticmethod
    def _mirror_size_to_bytes(size: str) -> int:
        """The literal value of a compact native MIRROR field."""
        return MirrorSize.parse(size).reported

    @classmethod
    def __mirror_progress(cls, status: LftpJobStatus, progress: tuple[str, str, str, str | None]) -> None:
        received, total = MirrorSize.parse(progress[0]), MirrorSize.parse(progress[1])
        percent = int(progress[2])
        speed = cls._size_to_bytes(progress[3]) if progress[3] else None
        raw = LftpJobStatus.TransferState(received.reported, total.reported, percent, speed, None)
        cls.__set_record_provenance(status, "got", raw)
        status.total_transfer_state = raw
        status.received_minimum = received.received_minimum(total, percent)

    @staticmethod
    def _eta_to_seconds(eta: str) -> int:
        """
        Parse the time string and return number of seconds
        :param eta:
        :return:
        """
        m = re.compile(LftpJobStatusParser.__TIME_UNITS_REGEX)
        result = m.search(eta)
        if not result:
            raise ValueError("String '{}' does not match the eta pattern".format(eta))
        # the [:-1] below remove the last character
        eta_d = int((result.group("eta_d") or '0d')[:-1])
        eta_h = int((result.group("eta_h") or '0h')[:-1])
        eta_m = int((result.group("eta_m") or '0m')[:-1])
        eta_s = int((result.group("eta_s") or '0s')[:-1])
        return eta_d*24*3600 + eta_h*3600 + eta_m*60 + eta_s

    @staticmethod
    def __set_record_provenance(
            status: LftpJobStatus, shape: str,
            transfer_state: LftpJobStatus.TransferState,
    ) -> None:
        """Retain only fixed parser form and field-presence provenance."""
        status.set_record_provenance(
            shape,
            bytes_present=shape == "got" and transfer_state.size_local is not None,
            percent_present=shape == "got" and transfer_state.percent_local is not None,
            speed_present=transfer_state.speed is not None,
            eta_present=transfer_state.eta is not None,
        )

    @staticmethod
    def __quoted_spans(line: str) -> list[tuple[int, int]]:
        spans: list[tuple[int, int]] = []
        index = 0
        while index < len(line):
            if line[index] == '"':
                end = index + 1
                escaped = False
                while end < len(line):
                    if escaped:
                        escaped = False
                    elif line[end] == "\\":
                        escaped = True
                    elif line[end] == '"':
                        spans.append((index, end + 1))
                        index = end
                        break
                    end += 1
            elif line[index] == "`":
                end = line.rfind("'")
                if end > index:
                    spans.append((index, end + 1))
                    index = end
            elif line[index] == "'" and (index == 0 or line[index - 1].isspace()):
                end = line.find("'", index + 1)
                if end > index:
                    spans.append((index, end + 1))
                    index = end
            index += 1
        return spans

    @classmethod
    def __has_status_command_echo(cls, line: str) -> bool:
        marker = cls.__STATUS_COMMAND_ECHO_MARKER
        if marker not in line or line == marker:
            return False

        if not cls.__STATUS_COMMAND_ECHO_STRUCTURED_LINE_REGEX.match(line):
            return False
        quoted_spans = cls.__quoted_spans(line)
        for occurrence in re.finditer(re.escape(marker), line):
            if any(start <= occurrence.start() < end for start, end in quoted_spans):
                continue
            if cls.__STATUS_COMMAND_ECHO_TOKEN_REGEX.match(line, occurrence.start()):
                return True
            if line.startswith(("\\mirror ", "\\chunk ", "\\transfer ", "`")):
                return True
        return False

    @staticmethod
    def __split_rendered_command_words(text: str) -> list[tuple[str, int, int]]:
        """Split LFTP's rendered command once while retaining escaped text."""
        words: list[tuple[str, int, int]] = []
        index = 0
        while index < len(text):
            while index < len(text) and text[index].isspace():
                index += 1
            if index >= len(text):
                break
            start = index
            value: list[str] = []
            quote: str | None = None
            while index < len(text):
                character = text[index]
                if character in "'\"" and (quote == character or (quote is None and index == start)):
                    quote = None if quote == character else character
                    index += 1
                    continue
                if character == "\\" and index + 1 < len(text):
                    value.extend((character, text[index + 1]))
                    index += 2
                    continue
                if quote is None and character.isspace():
                    break
                value.append(character)
                index += 1
            if quote is not None:
                raise _LftpKnownOptionsMirrorHeaderError("Unterminated quoted mirror argument")
            words.append(("".join(value), start, index))
        return words

    @classmethod
    def __parse_known_options_mirror_header(
            cls, line: str, prefix_pattern: re.Pattern[str],
    ) -> tuple[int, str, str, str, tuple[str, str, str, str | None] | None, frozenset[str]] | None:
        """Parse the directory form emitted by Queue without regex backtracking.

        Exact-final recovery emits many ``--exclude`` arguments.  Those status
        lines used to fall through to the broad legacy mirror regex when a
        connecting/listing or malformed form did not match.  Scan the known
        option grammar once and fail the snapshot closed when it is incomplete.
        """
        prefix = prefix_pattern.match(line)
        if prefix is None:
            return None
        remainder = line[prefix.end():]
        if "--exclude" not in remainder:
            return None
        words = cls.__split_rendered_command_words(remainder)
        known_options = {"--exclude", "--exclude-glob"}
        if not any(word in known_options for word, _, _ in words):
            return None

        positionals: list[tuple[str, int, int]] = []
        exclusions: set[str] = set()
        index = 0
        separator: int | None = None
        while index < len(words):
            word, start, end = words[index]
            if positionals and (word == "-c" or word in known_options):
                raise _LftpKnownOptionsMirrorHeaderError("Mirror options must precede positional paths")
            if word == "-c":
                index += 1
                continue
            if word in known_options:
                if index + 1 >= len(words):
                    raise _LftpKnownOptionsMirrorHeaderError("Mirror option is missing its argument")
                candidate = words[index + 1]
                # LFTP has historically rendered one trailing backslash form
                # ambiguously.  Preserve its legacy positional interpretation
                # without giving the broad regex this known-option header.
                following = words[index + 2: index + 4]
                if "\\ " in candidate[0] and (
                        len(following) == 1 or
                        (len(following) == 2 and following[0][0] != "--" and following[1][0] == "--")
                ):
                    positionals.append(candidate)
                    index += 2
                    continue
                if word == "--exclude" and candidate[0].startswith("^") and candidate[0].endswith("$"):
                    exclusions.add(candidate[0])
                index += 2
                continue
            if word == "--" and len(positionals) >= 2:
                separator = index
                break
            if word.startswith("-"):
                if positionals:
                    # Legacy status rendering can leave an unquoted path
                    # fragment such as ``-o`` between the two absolute paths.
                    # Exact known options were rejected above once positional
                    # parsing began; retain other fragments as path text.
                    positionals.append((word, start, end))
                    index += 1
                    continue
                raise _LftpKnownOptionsMirrorHeaderError("Unsupported mirror option in known-option status header")
            positionals.append((word, start, end))
            index += 1
        if len(positionals) > 2:
            path_starts = [
                offset for offset, (word, _, _) in enumerate(positionals) if word.startswith("/")
            ]
            if len(path_starts) < 2 or path_starts[0] != 0:
                raise _LftpKnownOptionsMirrorHeaderError("Known-option mirror header has ambiguous positional paths")
            local_start = path_starts[-1]
            remote_words = positionals[:local_start]
            local_words = positionals[local_start:]
            positionals = [
                (" ".join(word for word, _, _ in remote_words), remote_words[0][1], remote_words[-1][2]),
                (" ".join(word for word, _, _ in local_words), local_words[0][1], local_words[-1][2]),
            ]
        if len(positionals) != 2:
            raise _LftpKnownOptionsMirrorHeaderError("Known-option mirror header is missing positional paths")
        if separator is None:
            progress = None
        else:
            suffix = line[prefix.end() + words[separator][2]:]
            result = cls.__MIRROR_PROGRESS_SUFFIX_REGEX.match(suffix)
            if result is None:
                raise _LftpKnownOptionsMirrorHeaderError("Malformed mirror progress suffix")
            progress = (
                result.group("szlocal"), result.group("szremote"), result.group("pctlocal"), result.group("speed"),
            )
        flags = remainder[:positionals[0][1]].strip()
        return int(prefix.group("id")), flags, positionals[0][0], positionals[1][0], progress, frozenset(exclusions)

    @property
    def last_census_complete(self) -> bool:
        return getattr(self, "_LftpJobStatusParser__last_census_complete", False) is True

    @property
    def last_running_row_provenance(self) -> LftpRunningRowProvenance:
        return getattr(self, "_LftpJobStatusParser__last_running_row_provenance",
                       LftpRunningRowProvenance.UNAVAILABLE)

    def parse(self, output: str) -> List[LftpJobStatus]:
        native_poll.reset_frame()
        self.__last_census_complete = False
        self.__last_running_row_provenance = LftpRunningRowProvenance.UNAVAILABLE
        self.__last_parse_outcome = "not_attempted"
        try:
            return self.__parse(output)
        except Exception:
            self.__last_parse_outcome = "hard_error"
            raise

    def __parse(self, output: str) -> List[LftpJobStatus]:
        self.__last_parse_outcome = "not_attempted"
        statuses: list[LftpJobStatus] = []
        census = _MembershipParse()
        lines = [s.strip() for s in output.splitlines()]
        lines = list(filter(None, lines))  # remove blank lines
        # A standalone terminal control at the frame edge does not describe a
        # job. Keep the existing stricter census result and reject interior ones.
        controls = {"\x1b[?2004h", "\x1b[?2004l"}
        if any(line in controls for line in lines):
            job_lines = [index for index, line in enumerate(lines) if line not in controls]
            census.complete = False
            census.terminal_controls = True
            if job_lines and any(line in controls for line in lines[job_lines[0]:job_lines[-1]]):
                native_poll.note("interleaved_control")
                census.unknown = True
            lines = [lines[index] for index in job_lines]
        if any(LftpJobStatusParser.__STATUS_COMMAND_ECHO_BRACKETED_LINE_REGEX.match(line) for line in lines):
            self.__last_parse_outcome = "hard_error"
            raise LftpJobStatusParserError(
                "Lftp status output contained a bracketed status command echo"
            )
        # A queue command echoed before the status command is still part of
        # the captured framing. Check it before slicing away the preamble so
        # it cannot become a healthy empty snapshot.
        jobs_marker_index = next((i for i, l in enumerate(lines) if l == "jobs -v"), None)
        preamble = lines if jobs_marker_index is None else lines[:jobs_marker_index]
        if any(re.match(LftpJobStatusParser.__QUEUE_COMMAND_ECHO_REGEX, line) for line in preamble):
            self.__last_parse_outcome = "hard_error"
            raise LftpJobStatusParserError(
                "Lftp status output contained a queue command echo before the snapshot"
            )
        start = 0 if jobs_marker_index is None else jobs_marker_index + 1
        if start and lines[:jobs_marker_index]:
            native_poll.note("preamble")
            census.reject()
        lines = lines[start:]
        # A status poll can race with PTY echo from the preceding queue
        # command. That output is not a complete `jobs -v` snapshot, so it
        # must never be interpreted as an authoritative empty job list.
        if any(re.match(LftpJobStatusParser.__QUEUE_COMMAND_ECHO_REGEX, line) for line in lines):
            self.__last_parse_outcome = "hard_error"
            raise LftpJobStatusParserError(
                "Lftp status output contained a queue command echo instead of a complete snapshot"
            )
        if any(LftpJobStatusParser.__has_status_command_echo(line) for line in lines):
            self.__last_parse_outcome = "hard_error"
            raise LftpJobStatusParserError(
                "Lftp status command echo was interleaved with transfer progress"
            )
        # Duplicate command markers make the frame boundary ambiguous.
        if any(line == "jobs -v" for line in lines):
            native_poll.note("duplicate_marker")
            census.reject()
        lines = list(filter(lambda s: s != "jobs -v", lines))
        # A discarded log line cannot prove complete census membership.
        if any(re.match(r"^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}:\d{2}.*\s->\s.*$", line) for line in lines):
            native_poll.note("log_line")
            census.reject()
        lines = filter(lambda s: not re.match(r"^\d{4}-\d{2}-\d{2}\s\d{2}:\d{2}:\d{2}.*\s->\s.*$", s), lines)
        lines = deque(lines)
        has_wrong_type_failure = any(self.__is_wrong_type_failure_line(line) for line in lines)
        try:
            statuses += self.__parse_queue(lines, census)
        except _LftpKnownOptionsMirrorHeaderError as e:
            self.__last_parse_outcome = "hard_error"
            self.logger.warning("LftpJobStateParser rejecting malformed known-option queue output: {}".format(str(e)))
            self.logger.debug("Bad status output:\n{}".format(redact_credentials(output)))
            raise LftpJobStatusParserError("Lftp status output had incomplete queue membership") from e
        except ValueError as e:
            self.__last_parse_outcome = "partial_queue"
            self.logger.warning("LftpJobStateParser skipping bad queue output: {}".format(str(e)))
            self.logger.debug("Bad status output:\n{}".format(redact_credentials(output)))
            native_poll.note("partial_queue")
            return statuses
        try:
            statuses += self.__parse_jobs(lines, census)
        except ValueError as e:
            self.__last_parse_outcome = "hard_error"
            self.logger.warning("LftpJobStateParser skipping bad job output: {}".format(str(e)))
            self.logger.debug("Bad status output:\n{}".format(redact_credentials(output)))
            raise LftpJobStatusParserError("Lftp status output had incomplete job membership") from e
        if has_wrong_type_failure and statuses and not any(
            status.state == LftpJobStatus.State.RUNNING for status in statuses
        ):
            # This recognized terminal failure deliberately clears the stale
            # queue snapshot without raising; retain the failure classification.
            self.__last_parse_outcome = "hard_error"
            return []
        self.__last_parse_outcome = "complete_success" if statuses else "blank_empty"
        executing = census.executing
        running_headers = census.running_headers
        executing_id = re.match(r"^\[(\d+)\]\s", executing) if isinstance(executing, str) else None
        running_ids = [status.id for status in statuses if status.state == LftpJobStatus.State.RUNNING]
        legacy_match = census.complete and (
            executing is None or (executing_id is not None and
                                  running_headers.count(executing) == 1 and
                                  running_ids.count(int(executing_id.group(1))) == 1)
        )
        known_membership = not census.unknown and self.__unique_membership_rows(statuses, running_ids)
        repeated_mirrors = (known_membership and census.directory_position is None
                            and self.__only_repeated_mirror_rows(census))
        # A summary is redundant when every title has an exact standalone
        # counterpart and all other queue/running members are accounted for.
        complete_repeated_summary = (
            repeated_mirrors and executing is not None and not census.terminal_controls
            and all(posixpath.isabs(row.remote_path) and posixpath.isabs(row.local_path) for row in statuses)
        )
        complete_repeated_pget = known_membership and census.complete and self.__single_repeated_pget(census, statuses)
        verified_pgets = (known_membership and (complete_repeated_pget or bool(census.repeats))
                          and self.__verify_pget_titles(census, statuses))
        self.__last_census_complete = known_membership and (
            legacy_match or complete_repeated_summary or complete_repeated_pget or verified_pgets
        )
        if not self.__last_census_complete:
            if not known_membership:
                native_poll.note("unknown" if census.unknown else "duplicate_membership")
            elif census.terminal_controls:
                native_poll.note("terminal_control")
            elif census.repeats:
                native_poll.note("repeated_titles")
            else:
                native_poll.note("executing_mismatch")
        if running_ids and (self.__last_census_complete or repeated_mirrors):
            self.__last_running_row_provenance = LftpRunningRowProvenance.UNAMBIGUOUS
        return statuses

    @staticmethod
    def __unique_membership_rows(statuses: list[LftpJobStatus], running_ids: list[int]) -> bool:
        if len(running_ids) != len(set(running_ids)):
            native_poll.note("duplicate_running_id")
            return False
        # Queue positions are a different namespace from running job IDs.
        queued = [row.id for row in statuses if row.state is LftpJobStatus.State.QUEUED]
        if queued != list(range(1, len(queued) + 1)):
            native_poll.note("queue_sequence")
            return False
        targets = set()
        for row in statuses:
            if not row.remote_path or not row.local_path:
                native_poll.note("missing_paths")
                return False
            target = (posixpath.normpath(row.remote_path), posixpath.normpath(row.local_path))
            if target in targets:
                native_poll.note("duplicate_paths")
                return False
            targets.add(target)
        return True

    @classmethod
    def __verify_pget_titles(cls, census: _MembershipParse, statuses: list[LftpJobStatus]) -> bool:
        """Bind pget output directories only after verifying the entire repeated listing."""
        if (census.executing is None or census.terminal_controls
                or not census.parallel_details or census.queue_endpoint is None):
            native_poll.note(
                "title_missing_execution" if census.executing is None else
                "title_terminal_control" if census.terminal_controls else
                "title_missing_endpoint" if census.queue_endpoint is None else
                census.directory_reason(census.parallel_reason.removeprefix("queue_cd_"))
                if census.parallel_reason and census.parallel_reason.startswith("queue_cd_") else
                census.parallel_reason or "title_context"
            )
            return False
        if census.directory_position is not None:
            # When both commands arrived after SFTP learned its cwd, LFTP
            # prints the marker only before the first. Verify both absolute
            # commands below, including the one without its own marker.
            queued = len(census.queued_headers)
            if census.directory_position != queued and (census.directory_position, queued) != (1, 2):
                native_poll.note(census.directory_reason("layout"))
                return False
            if len(census.repeats) != 1 or any(row.type != LftpJobStatus.Type.PGET for row in statuses):
                native_poll.note(census.directory_reason("jobs"))
                return False
        summaries = [census.executing, *census.repeats]
        if (len(summaries) != len(census.running_headers)
                or len(summaries) + len(census.queued_headers) != len(statuses)
                or not any(cls.__PGET_HEADER_PREFIX_REGEX.match(line) for line in summaries)):
            native_poll.note("title_count_or_kind")
            return False
        expected = []
        for summary in summaries:
            if summary.endswith("/"):
                expected.append(summary)
                continue
            title, separator, rate = summary.rpartition(" --")
            suffix = (cls.__MIRROR_PROGRESS_SUFFIX_REGEX if cls.__MIRROR_HEADER_PREFIX_REGEX.match(title)
                      else cls.__PGET_TITLE_RATE_REGEX)
            if not title.endswith("/") or not suffix.fullmatch(rate):
                native_poll.note("title_rate")
                return False
            expected.append(title + " " + separator + rate)
        if Counter(expected) != Counter(census.running_headers):
            native_poll.note("title_mismatch")
            return False

        # A rate suffix belongs to the title, not the destination. Check
        # uniqueness again without it, including commands still in the queue.
        sources, destinations = set(), set()
        folders = set()
        directories = []
        roots = None
        for row, header in zip(statuses, [*census.queued_headers, *census.running_headers], strict=True):
            if (row.type not in (LftpJobStatus.Type.PGET, LftpJobStatus.Type.MIRROR) or row.id <= 0
                    or not posixpath.isabs(row.remote_path) or row.remote_path.startswith("//")
                    or row.remote_path.endswith("/")):
                native_poll.note("title_source")
                return False
            prefix = f"[{row.id}]" if row.state == LftpJobStatus.State.RUNNING else f"{row.id}."
            if row.type == LftpJobStatus.Type.MIRROR:
                # Only the ordinary folder command, with the exact source
                # and destination the job parser identified. Unknown flags
                # and a title without its file detail cannot retire a peer.
                if (row.state == LftpJobStatus.State.RUNNING and row.id not in census.mirror_children):
                    native_poll.note("mirror_detail")
                    return False
                title = header.rpartition("  --")[0] if row.state == LftpJobStatus.State.RUNNING else header
                command = title.removeprefix(prefix + " mirror -c ")
                remote, separator, suffix_text = command.rpartition(" " + row.local_path)
                if command == title or suffix_text or " -o " in remote:
                    native_poll.note("mirror_command")
                    return False
                local = row.local_path
            else:
                command = header.removeprefix(prefix + " pget -c ")
                remote, separator, local = command.partition(" -o ")
            if (command == header or not separator or " -o " in local
                    or remote not in (row.remote_path, f'"{row.remote_path}"', f"'{row.remote_path}'")):
                native_poll.note("title_command")
                return False
            if row.state == LftpJobStatus.State.RUNNING and not local.endswith("/"):
                if row.type != LftpJobStatus.Type.PGET or row.local_path != local:
                    native_poll.note("title_destination")
                    return False
                local = local.rpartition("  --")[0]
                directories.append((row, local))
            if (not posixpath.isabs(local) or local.startswith("//") or not local.endswith("/")
                    or " --" in local or any(c in header for c in "\t\x1b\x00")):
                native_poll.note("title_directory")
                return False
            source = posixpath.normpath(row.remote_path)
            if census.directory_position is not None:
                # A session cwd cannot alter absolute sibling commands. Do not
                # extend that inference to mixed roots or command-like text.
                pair = posixpath.dirname(source), local
                if (source != row.remote_path or posixpath.normpath(local) + "/" != local
                        or not re.fullmatch(r"/[A-Za-z0-9._/-]+", pair[0])
                        or not re.fullmatch(r"/[A-Za-z0-9._/-]+", local)
                        or not re.fullmatch(r"[A-Za-z0-9._-]+(?: [A-Za-z0-9._-]+)*", row.name)
                        or (row.state == LftpJobStatus.State.QUEUED and " " in remote and remote == row.remote_path)
                        or (roots is not None and roots != pair)):
                    native_poll.note(census.directory_reason("target"))
                    return False
                roots = pair
            destination = posixpath.join(posixpath.normpath(local), row.name)
            if source in sources or destination in destinations:
                native_poll.note("title_collision")
                return False
            if row.type == LftpJobStatus.Type.MIRROR:
                folders.add((source, destination))
            sources.add(source)
            destinations.add(destination)
        for folder, target in folders:
            if (any(path.startswith(folder + "/") for path in sources)
                    or any(path.startswith(target + "/") for path in destinations)):
                native_poll.note("title_overlap")
                return False
        # A literal path can look like a speed. Only the exact one-space
        # summary and two-space standalone title establish a rate suffix.
        # A mismatch anywhere leaves every parsed destination untouched.
        for row, directory in directories:
            row.local_path = directory
        return True

    @classmethod
    def __single_repeated_pget(cls, census: _MembershipParse, statuses: list[LftpJobStatus]) -> bool:
        """Verify the native one-job summary whose rate separator adds one space."""
        summary = census.executing
        if (len(statuses) != 1 or len(census.running_headers) != 1 or census.repeats or summary is None or
                not cls.__PGET_HEADER_PREFIX_REGEX.match(summary)):
            return False
        status = statuses[0]
        if (status.type != LftpJobStatus.Type.PGET or status.state != LftpJobStatus.State.RUNNING or
                not posixpath.isabs(status.remote_path) or not posixpath.isabs(status.local_path)):
            return False
        title, separator, rate = summary.rpartition(" --")
        return (bool(separator) and title.endswith("/") and cls.__PGET_TITLE_RATE_REGEX.fullmatch(rate) is not None
                and census.running_headers[0] == title + " " + separator + rate)

    @classmethod
    def __only_repeated_mirror_rows(cls, census: _MembershipParse) -> bool:
        """Verify discarded queue summaries against the standalone job rows."""
        if census.executing is None:
            return not census.repeats
        summaries = [census.executing, *census.repeats]
        if not all(cls.__MIRROR_HEADER_PREFIX_REGEX.match(line) for line in summaries):
            return False

        def exact_printings(line: str) -> tuple[str, ...]:
            # LFTP adds one separator space for the standalone job title.
            # Preserve the command, paths and complete progress suffix.
            head, separator, suffix = line.rpartition(" --")
            if separator and cls.__MIRROR_PROGRESS_SUFFIX_REGEX.fullmatch(suffix):
                return line, head + " " + separator + suffix
            return (line,)

        actual = Counter(census.running_headers)
        matched = set()
        for summary in summaries:
            printings = [printing for printing in exact_printings(summary) if actual[printing]]
            if len(printings) != 1 or actual[printings[0]] != 1 or printings[0] in matched:
                return False
            matched.add(printings[0])
        return True

    @staticmethod
    def __is_wrong_type_failure_line(line: str) -> bool:
        line = line.lstrip()
        return any(line.startswith(prefix) for prefix in LftpJobStatusParser.__WRONG_TYPE_FAILURE_PREFIXES)

    @staticmethod
    def __parse_jobs(lines: Deque[str], census: _MembershipParse | None = None) -> List[LftpJobStatus]:
        if census is None:
            census = _MembershipParse(complete=False, unknown=True)
        jobs: list[LftpJobStatus] = []
        logger = logging.getLogger("LftpJobStatusParser")

        # Header patterns
        # pget header
        pget_header_pattern = (r"^\[(?P<id>\d+)\]\s+"
                               r"(?P<command>pget|get)\s+"
                               r"(?P<flags>.*?)\s+"
                               r"(?P<lq>['\"]|)(?P<remote>.+)(?P=lq)\s+"  # greedy on purpose
                               r"-o\s+"
                               r"(?P<rq>['\"]|)(?P<local>.+)(?P=rq)$")  # greedy on purpose
        pget_header_m = re.compile(pget_header_pattern)

        # Mirror headers without Queue's known exclusion options use the
        # established compatibility regex below.  Known-option headers are
        # consumed by __parse_known_options_mirror_header before this point.
        mirror_header_pattern = (r"^\[(?P<id>\d+)\]\s+"
                                 r"mirror\s+"
                                 r"(?P<flags>.*?)\s+"
                                 r"(?P<lq>['\"]|)(?P<remote>.+)(?P=lq)\s+"  # greedy on purpose
                                 r"(?P<rq>['\"]|)(?P<local>.+)(?P=rq)\s+"  # greedy on purpose
                                 r"--\s+"
                                 r"(?P<szlocal>\d+\.?\d*\s?({msz})?)"  # size=0 has no units
                                 r"\/"
                                 r"(?P<szremote>\d+\.?\d*\s?({msz})?)\s+"  # size=0 has no units
                                 r"\((?P<pctlocal>\d+)%\)"
                                 r"(\s+(?P<speed>\d+\.?\d*\s?({sz}))\/s)?$")\
            .format(
                sz=LftpJobStatusParser.__SIZE_UNITS_REGEX,
                msz=LftpJobStatusParser.__MIRROR_SIZE_UNITS_REGEX,
            )
        mirror_header_m = re.compile(mirror_header_pattern)

        # mirror header (connecting or receiving file list)
        mirror_fl_header_pattern = (r"^\[(?P<id>\d+)\]\s+"
                                    r"mirror\s+"
                                    r"(?P<flags>.*?)\s+"
                                    r"(?P<lq>['\"]|)(?P<remote>.+)(?P=lq)\s+"  # greedy on purpose
                                    r"(?P<rq>['\"]|)(?P<local>.+)(?P=rq)$")  # greedy on purpose
        mirror_fl_header_m = re.compile(mirror_fl_header_pattern)

        # Data patterns
        filename_pattern = r"\\transfer\s" + LftpJobStatusParser.__QUOTED_FILE_NAME_REGEX
        filename_m = re.compile(filename_pattern)

        chunk_at_pattern = (r"^" + LftpJobStatusParser.__QUOTED_FILE_NAME_REGEX + r"\s+"
                            r"at\s+"
                            r"(?P<position>\d+)\s+"
                            r"(?:\(\d+%\)\s+)?"
                            r"((?P<speed>\d+\.?\d*\s?({sz}))\/s\s+)?"
                            r"(eta:(?P<eta>{eta})\s+)?"
                            r"\s*\[(?P<desc>.*)\]$")\
            .format(sz=LftpJobStatusParser.__SIZE_UNITS_REGEX,
                    eta=LftpJobStatusParser.__TIME_UNITS_REGEX)
        chunk_at_m = re.compile(chunk_at_pattern)

        chunk_at2_pattern = (r"^" + LftpJobStatusParser.__QUOTED_FILE_NAME_REGEX + r"\s+"
                             r"at\s+"
                             r"(?P<position>\d+)\s+"
                             r"(?:\(\d+%\))")
        chunk_at2_m = re.compile(chunk_at2_pattern)
        # A segment can lose its trailing connection description between reads.
        # Unlike the compatibility prefix match, consume the whole detail.
        # Require a number for every unit before checking their usual order.
        segment_eta = r"(?=(?:[0-9]+[dhms])+$)" + LftpJobStatusParser.__TIME_UNITS_REGEX
        segment_terse_m = re.compile(
            chunk_at2_pattern + r"(?: \d+(?:\.\d+)?(?:{})/s eta:{})?$".format(
                LftpJobStatusParser.__SIZE_UNITS_REGEX, segment_eta,
            )
        )

        chunk_got_pattern = (r"^" + LftpJobStatusParser.__QUOTED_FILE_NAME_REGEX + r",\s+"
                             r"got\s+"
                             r"(?P<szlocal>\d+)\s+"
                             r"of\s+"
                             r"(?P<szremote>\d+)\s+"
                             r"\((?P<pctlocal>\d+)%\)"
                             r"(\s+(?P<speed>\d+\.?\d*\s?({sz}))\/s)?"
                             r"(\seta:(?P<eta>{eta}))?")\
            .format(sz=LftpJobStatusParser.__SIZE_UNITS_REGEX,
                    eta=LftpJobStatusParser.__TIME_UNITS_REGEX)
        chunk_got_m = re.compile(chunk_got_pattern)

        chunk_header_pattern = r"^\\chunk\s+\d+(?:-\d+)?$"
        chunk_header_m = re.compile(chunk_header_pattern)

        chmod_header_pattern = (r"chmod\s"
                                r"(?P<name>.*)")
        chmod_header_m = re.compile(chmod_header_pattern)

        chmod_pattern = (LftpJobStatusParser.__QUOTED_FILE_NAME_REGEX +
                         r"\s\[\]")
        chmod_pattern_m = re.compile(chmod_pattern)

        mirror_pattern = (r"\\mirror\s"
                          + LftpJobStatusParser.__QUOTED_FILE_NAME_REGEX + r"\s+"
                          r"--\s+"
                          r"(?P<szlocal>\d+\.?\d*\s?({sz})?)"  # size=0 has no units
                          r"\/"
                          r"(?P<szremote>\d+\.?\d*\s?({sz})?)\s+"  # size=0 has no units
                          r"\((?P<pctlocal>\d+)%\)"
                          r"(\s+(?P<speed>\d+\.?\d*\s?({sz}))\/s)?$")\
            .format(sz=LftpJobStatusParser.__SIZE_UNITS_REGEX)
        mirror_m = re.compile(mirror_pattern)

        mirror_empty_pattern = (r"\\mirror\s"
                                + LftpJobStatusParser.__QUOTED_FILE_NAME_REGEX + r"\s*$")
        mirror_empty_m = re.compile(mirror_empty_pattern)

        queue_done_m = re.compile(LftpJobStatusParser.__QUEUE_DONE_REGEX)

        # Orphan progress lines lftp can emit outside a job context, e.g.:
        #   "3.0K/s eta:3m [Receiving data]"
        #   "10M/s eta:1h2m [Making data connection]"
        orphan_progress_pattern = (
            r"^(?:\d+\.?\d*\s?({sz}))\/s\s+"
            r"eta:({eta})\s+"
            r"\[.*\]$"
        ).format(
            sz=LftpJobStatusParser.__SIZE_UNITS_REGEX,
            eta=LftpJobStatusParser.__TIME_UNITS_REGEX,
        )
        orphan_progress_m = re.compile(orphan_progress_pattern)

        # Partial progress fragments from PTY line-wrap, e.g.:
        #   "/s eta:25m [Receiving data]"  (tail of "347.3K/s eta:25m ...")
        partial_progress_pattern = (
            r"^\/s\s+"
            r"eta:({eta})\s+"
            r"\[.*\]$"
        ).format(eta=LftpJobStatusParser.__TIME_UNITS_REGEX)
        partial_progress_m = re.compile(partial_progress_pattern)

        # Chunk line-wrap fragments from long filenames, e.g.:
        #   "tmos.7.1.DV.HDR.H.265-TheFarm.mkv' at 22283455338 (0%) 427.6K/s eta:28m [Receiving data]"
        chunk_wrap_pattern = (
            r"^(?:[^`\\].*)?'\s+at\s+\d+\s+"
            r"(?:\(\d+%\)\s+)?"
            r"(?:(?:\d+\.?\d*\s?({sz}))\/s\s+)?"
            r"(?:eta:({eta})\s+)?"
            r"\s*\[.*\]$"
        ).format(
            sz=LftpJobStatusParser.__SIZE_UNITS_REGEX,
            eta=LftpJobStatusParser.__TIME_UNITS_REGEX,
        )
        chunk_wrap_m = re.compile(chunk_wrap_pattern)

        prev_job = None
        segments = None

        def exact_progress(detail: str, remote: str) -> bool:
            match = chunk_at_m.fullmatch(detail) or chunk_got_m.fullmatch(detail) or chunk_at2_m.fullmatch(detail)
            return bool(match and match.group("name") == remote
                        and not re.search(r"\[\d+\]\s", detail[match.end("name"):]))

        while lines:
            line = lines.popleft()
            known_options_mirror = LftpJobStatusParser.__parse_known_options_mirror_header(
                line, LftpJobStatusParser.__MIRROR_HEADER_PREFIX_REGEX,
            )

            if LftpJobStatusParser.__is_wrong_type_failure_line(line) or \
                    line.startswith("mirror: Access failed:"):
                native_poll.note("failed_job")
                census.reject()
                continue

            # First line must be a valid job header
            if not (
                prev_job is not None or
                pget_header_m.match(line) or
                known_options_mirror is not None or
                mirror_header_m.match(line) or
                mirror_fl_header_m.match(line)
            ):
                if orphan_progress_m.match(line) or partial_progress_m.match(line) or chunk_wrap_m.match(line):
                    logger.warning("Skipping orphan lftp progress line: '%s'", line)
                    native_poll.note("orphan_progress")
                    census.reject()
                    continue
                raise ValueError("First line is not a matching header '{}'".format(line))

            # Search for pget header
            result = pget_header_m.search(line)
            if result:
                census.running_headers.append(line)
                # Next line must be the sftp line
                if len(lines) < 1 or "sftp" not in lines[0]:
                    raise ValueError("Missing the 'sftp' line for pget header '{}'".format(line))
                if re.fullmatch(r"sftp://\S+@\S+", lines[0]) is None:
                    native_poll.note("endpoint")
                    census.reject()
                if (lines[0].split("/", 3)[:3] != (census.queue_endpoint or "").split("/")
                        or census.directory_position is not None and lines[0] != census.queue_session):
                    census.reject_parallel("title_endpoint_mismatch")
                lines.popleft()  # pop the 'sftp' line

                # Data line may not exist. Peek before consuming so a following
                # job header stays in the outer loop when no chunk data exists.
                result_at = None
                result_at2 = None
                result_got = None
                if lines and (
                        chunk_at_m.search(lines[0]) or
                        chunk_at2_m.search(lines[0]) or
                        chunk_got_m.search(lines[0])
                ):
                    line = lines.popleft()  # data line
                    result_at = chunk_at_m.search(line)
                    result_at2 = chunk_at2_m.search(line)
                    result_got = chunk_got_m.search(line)
                    if census.executing and not exact_progress(line, result.group("remote")):
                        census.reject_parallel("title_pget_progress")

                id_ = int(result.group("id"))
                name = os.path.basename(os.path.normpath(result.group("remote")))
                flags = result.group("flags")
                type_ = (LftpJobStatus.Type.GET
                         if result.group("command") == "get"
                         else LftpJobStatus.Type.PGET)
                status = LftpJobStatus(job_id=id_,
                                       job_type=type_,
                                       state=LftpJobStatus.State.RUNNING,
                                       name=name,
                                       flags=flags,
                                       remote_path=result.group("remote"),
                                       local_path=result.group("local"))
                record_shape = "none"
                if at := result_at or result_at2:
                    if result.group("remote") != at.group("name"):
                        raise ValueError("Mismatch between pget names '{}' vs '{}'".format(
                            result.group("remote"), at.group("name")
                        ))
                    # For SeedSync's single stream the output position includes
                    # the resumed prefix. A PGET segment has only its own offset.
                    position = None
                    if type_ is LftpJobStatus.Type.GET and flags == "-c" and at.end() == len(line):
                        position = int(at.group("position")) or None
                    speed = result_at and result_at.group("speed")
                    eta = result_at and result_at.group("eta")
                    transfer_state = LftpJobStatus.TransferState(
                        position, None, None,
                        LftpJobStatusParser._size_to_bytes(speed) if speed else None,
                        LftpJobStatusParser._eta_to_seconds(eta) if eta else None,
                    )
                    record_shape = "at"
                elif result_got:
                    got_group_basename = os.path.basename(os.path.normpath(result_got.group("name")))
                    if got_group_basename != name:
                        raise ValueError("Mismatch: filename '{}' but chunk data for '{}'"
                                         .format(name, got_group_basename))
                    size_local = int(result_got.group("szlocal"))
                    size_remote = int(result_got.group("szremote"))
                    percent_local = int(result_got.group("pctlocal"))
                    speed = None
                    if result_got.group("speed"):
                        speed = LftpJobStatusParser._size_to_bytes(result_got.group("speed"))
                    eta = None
                    if result_got.group("eta"):
                        eta = LftpJobStatusParser._eta_to_seconds(result_got.group("eta"))
                    transfer_state = LftpJobStatus.TransferState(
                        size_local,
                        size_remote,
                        percent_local,
                        speed,
                        eta
                    )
                    record_shape = "got"
                else:
                    # No data line at all
                    transfer_state = LftpJobStatus.TransferState(None, None, None, None, None)

                LftpJobStatusParser.__set_record_provenance(status, record_shape, transfer_state)
                status.total_transfer_state = transfer_state
                jobs.append(status)
                prev_job = status
                continue

            if known_options_mirror is not None:
                census.reject_parallel("title_mirror_options")
                census.running_headers.append(line)
                id_, flags, remote_path, local_path, progress, exclusions = known_options_mirror
                status = LftpJobStatus(job_id=id_,
                                       job_type=LftpJobStatus.Type.MIRROR,
                                       state=LftpJobStatus.State.RUNNING,
                                       name=os.path.basename(os.path.normpath(remote_path)),
                                       flags=flags,
                                       remote_path=remote_path,
                                       local_path=local_path,
                                       mirror_exclusion_patterns=exclusions)
                if progress is not None:
                    LftpJobStatusParser.__mirror_progress(status, progress)
                else:
                    LftpJobStatusParser.__set_record_provenance(
                        status, "none", LftpJobStatus.TransferState(None, None, None, None, None),
                    )
                jobs.append(status)
                prev_job = status
                continue

            # Search for mirror header
            result = mirror_header_m.search(line)
            if result:
                census.running_headers.append(line)
                id_ = int(result.group("id"))
                name = os.path.basename(os.path.normpath(result.group("remote")))
                flags = result.group("flags")
                type_ = LftpJobStatus.Type.MIRROR
                status = LftpJobStatus(job_id=id_,
                                       job_type=type_,
                                       state=LftpJobStatus.State.RUNNING,
                                       name=name,
                                       flags=flags,
                                       remote_path=result.group("remote"),
                                       local_path=result.group("local"))
                LftpJobStatusParser.__mirror_progress(status, (
                    result.group("szlocal"), result.group("szremote"), result.group("pctlocal"), result.group("speed"),
                ))
                jobs.append(status)
                prev_job = status
                # Continue the outer loop
                continue

            # Search for mirror connecting header
            # Note: this must be after the more restrictive mirror header above
            result = mirror_fl_header_m.search(line)
            if result:
                census.reject_parallel("title_mirror_connecting")
                census.running_headers.append(line)
                # There may be a 'Connecting' or 'cd' line ahead, but not always
                if lines and (
                        lines[0].startswith("Getting file list") or
                        lines[0].startswith("cd ")
                ):
                    lines.popleft()  # pop the connecting line
                id_ = int(result.group("id"))
                name = os.path.basename(os.path.normpath(result.group("remote")))
                flags = result.group("flags")
                type_ = LftpJobStatus.Type.MIRROR
                status = LftpJobStatus(job_id=id_,
                                       job_type=type_,
                                       state=LftpJobStatus.State.RUNNING,
                                       name=name,
                                       flags=flags,
                                       remote_path=result.group("remote"),
                                       local_path=result.group("local"))
                LftpJobStatusParser.__set_record_provenance(
                    status, "none", LftpJobStatus.TransferState(None, None, None, None, None),
                )
                jobs.append(status)
                prev_job = status
                # Continue the outer loop
                continue

            # Compatibility parsing below can ignore or partially consume a
            # detail. A mixed census needs an exact child or segment instead.
            if census.executing and census.parallel_details:
                if prev_job is None or not lines:
                    census.reject_parallel("title_missing_detail")
                elif prev_job.type == LftpJobStatus.Type.MIRROR:
                    if chunk_header_m.fullmatch(line):
                        if segments is None or not segments.accept(
                                prev_job.id, line, chunk_at_m.fullmatch(lines[0]) or segment_terse_m.fullmatch(lines[0])):
                            census.reject_parallel("title_mirror_segment")
                    else:
                        segments = None
                        child = filename_m.fullmatch(line)
                        name = child.group("name") if child else ""
                        if (not name or any(part in ("", ".", "..") for part in name.split("/"))
                                or re.search(r"\[\d+\]\s+(?:mirror|pget|get)\s", name)
                                or name in census.mirror_children.get(prev_job.id, ())
                                or not exact_progress(lines[0], posixpath.basename(name))):
                            census.reject_parallel("title_mirror_child")
                        else:
                            census.mirror_children.setdefault(prev_job.id, set()).add(name)
                            got = chunk_got_m.fullmatch(lines[0])
                            if got and len(got["szremote"]) <= 19 and int(got["szlocal"]) <= int(got["szremote"]):
                                segments = _MirrorSegments(prev_job.id, got["name"], int(got["szremote"]))
                elif not chunk_header_m.fullmatch(line) or not (
                        exact_progress(lines[0], prev_job.remote_path)
                        or ((short := segment_terse_m.fullmatch(lines[0])) and short["name"] == prev_job.remote_path)):
                    census.reject_parallel("title_pget_segment")

            # Search for filename
            result = filename_m.search(line)
            if result:
                name = result.group("name")
                # Peek before consuming so a following job header stays in the
                # outer loop when this transfer emitted no chunk data.
                if not lines or not lines[0].startswith("`"):
                    continue
                line = lines.popleft()
                result_at = chunk_at_m.search(line)
                result_at2 = chunk_at2_m.search(line)
                result_got = chunk_got_m.search(line)
                assert prev_job is not None
                if result_at:
                    # filename is full path, but chunk name is only normpath
                    if result_at.group("name") != os.path.basename(os.path.normpath(name)):
                        raise ValueError("Mismatch: filename '{}' but chunk data for '{}'"
                                         .format(name, result_at.group("name")))
                    size_local = None
                    percent_local = None
                    speed = None
                    if result_at.group("speed"):
                        speed = LftpJobStatusParser._size_to_bytes(result_at.group("speed"))
                    eta = None
                    if result_at.group("eta"):
                        eta = LftpJobStatusParser._eta_to_seconds(result_at.group("eta"))
                    file_status = LftpJobStatus.TransferState(
                        size_local,
                        None,
                        percent_local,
                        speed,
                        eta
                    )
                    prev_job.add_active_file_transfer_state(name, file_status)
                elif result_at2:
                    # filename is full path, but chunk name is only normpath
                    if result_at2.group("name") != os.path.basename(os.path.normpath(name)):
                        raise ValueError("Mismatch: filename '{}' but chunk data for '{}'"
                                         .format(name, result_at2.group("name")))
                    file_status = LftpJobStatus.TransferState(None, None, None, None, None)
                    prev_job.add_active_file_transfer_state(name, file_status)
                elif result_got:
                    if result_got.group("name") != os.path.basename(os.path.normpath(name)):
                        raise ValueError("Mismatch: filename '{}' but chunk data for '{}'"
                                         .format(name, result_got.group("name")))
                    size_local = int(result_got.group("szlocal"))
                    size_remote = int(result_got.group("szremote"))
                    percent_local = int(result_got.group("pctlocal"))
                    speed = None
                    if result_got.group("speed"):
                        speed = LftpJobStatusParser._size_to_bytes(result_got.group("speed"))
                    eta = None
                    if result_got.group("eta"):
                        eta = LftpJobStatusParser._eta_to_seconds(result_got.group("eta"))
                    file_status = LftpJobStatus.TransferState(
                        size_local,
                        size_remote,
                        percent_local,
                        speed,
                        eta
                    )
                    prev_job.add_active_file_transfer_state(name, file_status)
                else:
                    raise ValueError("Missing chunk data for filename '{}'".format(name))
                # Continue the outer loop
                continue

            # Search for but ignore "\mirror" line
            result = mirror_m.search(line)
            if result:
                # Continue the outer loop
                continue
            result = mirror_empty_m.search(line)
            if result:
                name = result.group("name")
                # One of these lines may follow, ignore it as well
                #    "Getting files list"
                #    "cd"
                #    "<name>: "
                #    "mkdir"
                if lines:
                    following = lines[0]
                    if following.startswith(("Getting file list", "cd ", "mkdir ")) or following == f"{name}:":
                        lines.popleft()
                    elif "Getting file list" in following:
                        # The compatible parser consumes this loose match. A
                        # job header can also contain these words in its path.
                        native_poll.note("ambiguous_list")
                        census.unknown = True
                        lines.popleft()
                # Continue the outer loop
                continue

            if prev_job is not None and (
                    line.startswith("Getting file list") or
                    line.startswith("cd ")
            ):
                continue

            # Search for but ignore "\chunk" line
            result = chunk_header_m.search(line)
            if result:
                # Also ignore the following chunk data line when lftp emits one.
                if lines and lines[0].startswith("`"):
                    lines.popleft()
                # Continue the outer loop
                continue

            # Search for but ignore "chmod" line
            result = chmod_header_m.search(line)
            if result:
                name = result.group("name")
                # Also ignore the next one or two lines
                if not lines or not lines[0].startswith("file:"):
                    raise ValueError("Missing 'file:' line for chmod '{}'".format(name))
                lines.popleft()
                if lines:
                    result_chmod = chmod_pattern_m.search(lines[0])
                    if result_chmod:
                        name_chmod = result_chmod.group("name")
                        if name != name_chmod:
                            raise ValueError("Mismatch in names chmod '{}'".format(name))
                        if not chmod_pattern_m.fullmatch(lines[0]):
                            native_poll.note("chmod")
                            census.unknown = True
                        lines.popleft()
                # Continue the outer loop
                continue

            # Search for the Done line, but it better be the last line
            result = queue_done_m.match(line)
            if result:
                native_poll.note("queue_done")
                census.reject()
                if lines:
                    raise ValueError("There are more lines after the 'Done' line")
                # Continue the outer loop
                continue

            if prev_job is not None:
                logger.warning("Skipping unrecognized line inside job context: '%s'", line)
                native_poll.note("job_detail")
                census.reject()
                continue

            if orphan_progress_m.match(line) or partial_progress_m.match(line) or chunk_wrap_m.match(line):
                logger.warning("Skipping orphan lftp progress line: '%s'", line)
                native_poll.note("orphan_progress")
                census.reject()
                continue

            # If we got here, then we don't know how to parse this line
            raise ValueError("Unable to parse line '{}'".format(line))
        return jobs

    @staticmethod
    def __parse_queue(lines: Deque[str], census: _MembershipParse | None = None) -> List[LftpJobStatus]:
        if census is None:
            census = _MembershipParse(complete=False, unknown=True)
        queue: list[LftpJobStatus] = []

        queue_done_m = re.compile(LftpJobStatusParser.__QUEUE_DONE_REGEX)
        if len(lines) == 1:
            if not queue_done_m.match(lines[0]):
                raise ValueError("Unrecognized line '{}'".format(lines[0]))
            lines.popleft()
            native_poll.note("terminal_notice")
            census.reject()  # terminal notice has no membership census

        if lines:
            # Look for the header lines
            if len(lines) < 2:
                raise ValueError("Missing queue header")
            header1_pattern = r"^\[\d+\] queue \((?:sftp|ftp|ftps)://.*@.*\)(?:\s+--\s+(?:\d+\.\d+|\d+)\s(?:{})\/s)?$"\
                              .format(LftpJobStatusParser.__SIZE_UNITS_REGEX)
            header2_pattern = "^(?:sftp|ftp|ftps)://.*@.*$"
            line = lines.popleft()
            if not re.match(header1_pattern, line):
                raise ValueError("Missing queue header line 1: {}".format(line))
            endpoint = re.match(r"^\[\d+\] queue \((sftp://[^/\s]+)\)", line)
            queue_header = line
            line = lines.popleft()
            if not re.match(header2_pattern, line):
                raise ValueError("Missing queue header line 2: {}".format(line))
            if endpoint and re.fullmatch(re.escape(endpoint[1]) + r"(?:/\S*)?", line):
                census.queue_endpoint = endpoint[1]
                if (re.fullmatch(r"sftp://[A-Za-z0-9._+-]+:?@[A-Za-z0-9.-]+(?::[0-9]+)?", endpoint[1])
                        and queue_header.count(")") == 1):
                    census.queue_session = line
            if not lines:
                raise ValueError("Missing queue status")

            # Look for 'Now executing' lines
            line = lines.popleft()
            if re.match("Queue is stopped.", line):
                if line != "Queue is stopped.":
                    native_poll.note("queue_stopped")
                    census.reject()
            elif re.match("Now executing:", line):
                if not line.startswith("Now executing: "):
                    native_poll.note("executing_prefix")
                    census.reject()
                census.executing = line[len("Now executing:"):].strip()
                # Remove any more lines associated with 'now executing'
                while lines and re.match(r"^-\[\d+\]", lines[0]):
                    census.complete = False
                    census.repeats.append(lines.popleft()[1:])
            elif line != "Queue is running.":
                native_poll.note("queue_state")
                census.reject()

            # Look for the actual queue
            if lines and re.match("Commands queued:", lines[0]):
                if lines[0] != "Commands queued:":
                    native_poll.note("queue_heading")
                    census.reject()
                queue_count_before = len(queue)
                lines.popleft()
                if not lines:
                    raise ValueError("Missing queued commands")

                # Parse the queued commands
                queue_pget_pattern = (r"^(?P<id>\d+)\.\s+"
                                      r"(?P<command>pget|get)\s+"
                                      r"(?P<flags>.*?)\s+"
                                      r"(?P<lq>[\'\"]|)(?P<remote>.+)(?P=lq)\s+"  # greedy on purpose
                                      r"(?:-o\s+)"
                                      r"(?P<rq>[\'\"]|)(?P<local>.+)(?P=rq)$")  # greedy on purpose
                queue_pget_m = re.compile(queue_pget_pattern)
                queue_mirror_pattern = (r"^(?P<id>\d+)\.\s+"
                                        r"mirror\s+"
                                        r"(?P<flags>.*?)\s+"
                                        r"(?P<lq>[\'\"]|)(?P<remote>.+)(?P=lq)\s+"  # greedy on purpose
                                        r"(?P<rq>[\'\"]|)(?P<local>.+)(?P=rq)$")  # greedy on purpose
                queue_mirror_m = re.compile(queue_mirror_pattern)
                while lines:
                    line = lines[0]
                    if re.match(r"^\d+\.", line):
                        # header line
                        lines.popleft()

                        if "jobs -v" in line:
                            native_poll.note("queue_echo")
                            census.reject()
                            logging.getLogger("LftpJobStatusParser").warning(
                                "Failed to parse queue line, skipping: {}".format(line)
                            )
                            while lines and not (
                                re.match(r"^\d+\.", lines[0]) or
                                re.match(r"^cd\s.*$", lines[0]) or
                                re.match(r"^\[\d+\]", lines[0]) or
                                queue_done_m.match(lines[0])
                            ):
                                lines.popleft()
                            continue

                        known_options_mirror = LftpJobStatusParser.__parse_known_options_mirror_header(
                            line, LftpJobStatusParser.__MIRROR_QUEUE_HEADER_PREFIX_REGEX,
                        )
                        if known_options_mirror is not None:
                            id_, flags, remote, local, _, _ = known_options_mirror
                            queue.append(LftpJobStatus(
                                job_id=id_, job_type=LftpJobStatus.Type.MIRROR,
                                state=LftpJobStatus.State.QUEUED,
                                name=os.path.basename(os.path.normpath(remote)), flags=flags,
                                remote_path=remote, local_path=local,
                            ))
                            continue
                        result_pget = queue_pget_m.match(line)
                        result_mirror = queue_mirror_m.match(line)
                        census.queued_headers.append(line)
                        if result_pget:
                            type_ = (LftpJobStatus.Type.GET
                                     if result_pget.group("command") == "get"
                                     else LftpJobStatus.Type.PGET)
                            result = result_pget
                        elif result_mirror:
                            type_ = LftpJobStatus.Type.MIRROR
                            result = result_mirror
                        else:
                            native_poll.note("queued_command")
                            census.reject()
                            logging.getLogger("LftpJobStatusParser").warning(
                                "Failed to parse queue line, skipping: {}".format(line)
                            )
                            while lines and not (
                                re.match(r"^\d+\.", lines[0]) or
                                re.match(r"^cd\s.*$", lines[0]) or
                                re.match(r"^\[\d+\]", lines[0]) or
                                queue_done_m.match(lines[0])
                            ):
                                lines.popleft()
                            continue
                        id_ = int(result.group("id"))
                        name = os.path.basename(os.path.normpath(result.group("remote")))
                        flags = result.group("flags")
                        status = LftpJobStatus(job_id=id_,
                                               job_type=type_,
                                               state=LftpJobStatus.State.QUEUED,
                                               name=name,
                                               flags=flags,
                                               remote_path=result.group("remote"),
                                               local_path=result.group("local"))
                        queue.append(status)
                    elif re.match(r"^cd\s.*$", line):
                        # After SFTP learns its working directory, LFTP may
                        # prefix a queued command with that same cwd.
                        # Only the full parallel title check can prove closure.
                        census.complete = False
                        lines.popleft()
                        directory = line[3:]
                        if census.directory_position is not None:
                            census.reject_parallel("queue_cd_multiple")
                            continue
                        census.directory_position = len(queue) + 1
                        if (not re.fullmatch(r"cd /[A-Za-z0-9._/-]+", line)
                                or posixpath.normpath(directory) != directory or directory.startswith("//")):
                            census.reject_parallel("queue_cd_path")
                        elif not census.queue_endpoint or census.queue_session != census.queue_endpoint + directory:
                            census.reject_parallel("queue_cd_session")
                        elif not lines or not lines[0].startswith(f"{len(queue) + 1}. pget -c "):
                            census.reject_parallel("queue_cd_command")
                    else:
                        # no match, exit loop
                        break

                if len(queue) == queue_count_before:
                    native_poll.note("empty_queue")
                    census.reject()

            # Look for the done line
            if lines and queue_done_m.match(lines[0]):
                native_poll.note("queue_tail")
                census.reject()
                lines.popleft()

        return queue
