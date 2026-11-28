"""Private status census is stricter than ordinary parser compatibility."""
import pytest
from lftp.job_status_parser import LftpJobStatusParser, LftpJobStatusParserError

PREFIX = '[0] queue (sftp://user:@host)\nsftp://user:@host/remote\n'

@pytest.mark.parametrize('body, count', [
    ('Queue is stopped.\nCommands queued:\n1. pget -c /remote/a -o /local/a\n', 1),
    ('Queue is stopped.\nCommands queued:\n1. mirror -c /remote/a /local/a\n', 1),
    ('Queue is running.\n[1] mirror -c /remote/a /local/a\nGetting file list\n', 1),
])
def test_complete_supported_frames(body, count):
    parser = LftpJobStatusParser()
    assert len(parser.parse(PREFIX + body)) == count
    assert parser.last_census_complete is True


def test_clean_blank_and_terminal_notice_are_distinct():
    parser = LftpJobStatusParser()
    assert parser.parse('') == [] and parser.last_census_complete is True
    assert parser.parse('[1] Done (queue (sftp://user:@host))\n') == []
    assert parser.last_census_complete is False

@pytest.mark.parametrize('body', [
    'Queue is stopped.\nCommands queued:\n1. pget -c /remote/a -o /local/a\n2. unsupported whatever\n',
    'Queue is running.\n[1] mirror -c /remote/a /local/a\nGetting file list\nunrecognized detail\n',
    'Queue is running.\n`orphan\' at 10\n',
    'Queue is running.\nget: Access failed: Wrong type\n',
    'unrecognized queue status\n',
])
def test_silent_or_partial_input_never_authorizes_census(body):
    parser = LftpJobStatusParser()
    try:
        parser.parse(PREFIX + body)
    except LftpJobStatusParserError:
        pass
    assert parser.last_census_complete is False

def test_actual_status_private_census_preserves_normal_health():
    from unittest.mock import MagicMock
    from tests.unittests.test_lftp.test_lftp import TestLftp
    backend = TestLftp._build_status_poll_test_lftp()
    backend._Lftp__job_status_parser = LftpJobStatusParser()
    backend._Lftp__run_command = MagicMock(return_value='[1] Done (queue (sftp://user:@host))\n')
    statuses, healthy, census = backend._status_with_private_census()
    assert statuses == [] and healthy is True and census is False
    backend._Lftp__run_command = MagicMock(return_value='')
    statuses, healthy, census = backend._status_with_private_census()
    assert statuses == [] and healthy is True and census is True

@pytest.mark.parametrize('announced,rows,expected', [
    ('[1] mirror -c /remote/a /local/a', '[1] mirror -c /remote/a /local/a\nGetting file list\n', True),
    ('[1] mirror -c /remote/a /local/a', '[2] mirror -c /remote/b /local/b\nGetting file list\n', False),
    ('[1] mirror -c /remote/a /local/a', '[1] mirror -c /remote/a /local/a\nGetting file list\n[1] mirror -c /remote/a /local/a\nGetting file list\n', False),
    ('[1] mirror -c /remote/a /local/a', '[1] mirror -c /remote/a /local/a\nGetting file list\n[1] mirror -c /remote/b /local/b\nGetting file list\n', False),
    ('[1] mirror -c /remote/a /local/a', '-[2] unclassified\n[1] mirror -c /remote/a /local/a\nGetting file list\n', False),
])
def test_executing_header_requires_unique_recognized_running_match(announced, rows, expected):
    parser = LftpJobStatusParser()
    parser.parse(PREFIX + 'Now executing: ' + announced + '\n' + rows)
    assert parser.last_census_complete is expected


def test_swallowed_job_header_cannot_certify_census():
    parser = LftpJobStatusParser()
    output = (PREFIX + 'Queue is running.\n'
              '[1] pget -c /remote/a -o /local/a\n'
              '[2] pget -c sftp://user@host/remote/b -o /local/b\n')
    assert len(parser.parse(output)) == 1
    assert parser.last_census_complete is False


@pytest.mark.parametrize('section', [
    'Commands queued: unparsed suffix\n1. pget -c /remote/a -o /local/a\n',
    'Commands queued:\ncd /remote\n',
])
def test_announced_queue_requires_exact_header_and_recognized_row(section):
    parser = LftpJobStatusParser()
    parser.parse(PREFIX + 'Queue is stopped.\n' + section)
    assert parser.last_census_complete is False
