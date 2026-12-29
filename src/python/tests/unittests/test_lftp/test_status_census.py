"""Private status census is stricter than ordinary parser compatibility."""
import pytest
from lftp.job_status_parser import LftpJobStatusParser, LftpJobStatusParserError, LftpRunningRowProvenance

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


@pytest.mark.parametrize("prompt_arrives", [True, False])
def test_owned_status_timeout_drains_without_another_command_or_census(prompt_arrives):
    from unittest.mock import MagicMock
    from pexpect import TIMEOUT
    from tests.unittests.test_lftp.test_lftp import TestLftp

    backend = TestLftp._build_status_poll_test_lftp()
    process = backend._Lftp__process

    def failed_status():
        backend._Lftp__response_pending = True
        backend._Lftp__last_status_poll_healthy = False
        backend._Lftp__last_status_poll_failure_reason = "timeout"
        return []

    backend.status = MagicMock(side_effect=failed_status)
    process.expect.side_effect = None if prompt_arrives else TIMEOUT("pending reply still incomplete")
    process.before = b""

    assert backend._status_with_private_census(settle_timed_out_reply=True) == ([], False, False)
    process.expect.assert_called_once()
    process.send.assert_not_called()
    process.sendline.assert_not_called()
    assert backend._Lftp__response_pending is (not prompt_arrives)
    assert backend.last_status_poll_failure_reason == "timeout"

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


FIRST = '[1] mirror -c /remote/first /local/first'
SECOND = '[2] mirror -c /remote/second /local/second'
RUNNING = f'{FIRST}  -- 5/20 (25%)\n{SECOND}  -- 9/20 (45%)\n'
SUMMARY = f'Now executing: {FIRST} -- 5/20 (25%)\n-{SECOND} -- 9/20 (45%)\n'
SINGLE = f'Now executing: {SECOND} -- 9/20 (45%)\n{SECOND}  -- 9/20 (45%)\n'


def test_duplicate_summary_spacing_cannot_claim_one_standalone_job_twice():
    parser = LftpJobStatusParser()
    duplicate = f'Now executing: {SECOND} -- 9/20 (45%)\n-{SECOND}  -- 9/20 (45%)\n'
    assert len(parser.parse(PREFIX + duplicate + f'{SECOND}  -- 9/20 (45%)\n')) == 1
    assert parser.last_census_complete is False
    assert parser.last_running_row_provenance is not LftpRunningRowProvenance.UNAMBIGUOUS


@pytest.mark.parametrize('lead,rows,running,queued', [
    (f'Now executing: {SECOND} -- 9/20 (45%)\n', f'{SECOND}  -- 9/20 (45%)\n', [2], []),
    (SUMMARY, RUNNING, [1, 2], []),
    (SUMMARY + 'Commands queued:\n1. mirror -c /remote/third /local/third\n', RUNNING, [1, 2], [1]),
])
def test_complete_summary_uses_unique_standalone_jobs_and_keeps_distinct_queued_rows(lead, rows, running, queued):
    from lftp.job_status import LftpJobStatus

    parser = LftpJobStatusParser()
    statuses = parser.parse(PREFIX + lead + rows)
    assert parser.last_census_complete is True
    assert [row.id for row in statuses if row.state is LftpJobStatus.State.RUNNING] == running
    assert [row.id for row in statuses if row.state is LftpJobStatus.State.QUEUED] == queued


@pytest.mark.parametrize('summary,standalone,extra,expected', [
    ('[2] pget -c /remote/peer -o /stage/ -- 768.3 KiB/s',
     '[2] pget -c /remote/peer -o /stage/  -- 768.3 KiB/s', '', True),
    ('[3] pget -c /remote/peer -o /stage/ -- 768.3 KiB/s',
     '[2] pget -c /remote/peer -o /stage/  -- 768.3 KiB/s', '', False),
    ('[2] pget -c /remote/peer -o /other/ -- 768.3 KiB/s',
     '[2] pget -c /remote/peer -o /stage/  -- 768.3 KiB/s', '', False),
    ('[2] pget -c /remote/peer -o /stage/ -- 1 KiB/s',
     '[2] pget -c /remote/peer -o /stage/  -- 768.3 KiB/s', '', False),
    ('[2] pget -c /remote/peer -o /stage/ -- 768.3 KiB/s',
     '[2] pget -c /remote/peer -o /stage/   -- 768.3 KiB/s', '', False),
    ('[2] pget -c remote/peer -o /stage/ -- 768.3 KiB/s',
     '[2] pget -c remote/peer -o /stage/  -- 768.3 KiB/s', '', False),
    ('[2] pget -c /remote/peer -o /stage/ -- 768.3 KiB/s',
     '[2] pget -c /remote/peer -o /stage/  -- 768.3 KiB/s',
     '-[2] pget -c /remote/peer -o /stage/ -- 768.3 KiB/s\n', False),
    ('[2] pget -c /remote/peer -o /stage/ -- 768.3 KiB/s',
     '[2] pget -c /remote/peer -o /stage/  -- 768.3 KiB/s',
     'Commands queued:\n1. pget -c /remote/target -o /stage/\n', False),
])
def test_native_pget_rate_title_requires_one_exact_supported_peer(summary, standalone, extra, expected):
    parser = LftpJobStatusParser()
    frame = f'{PREFIX}Now executing: {summary}\n{extra}{standalone}\nsftp://user:@host/remote\n'
    rows = parser.parse(frame)
    assert rows[-1].id == 2
    assert parser.last_census_complete is expected
    assert parser.last_running_row_provenance is (
        LftpRunningRowProvenance.UNAMBIGUOUS if expected else LftpRunningRowProvenance.UNAVAILABLE
    )


def test_native_pget_rate_title_cannot_authorize_terminal_control_frame():
    parser = LftpJobStatusParser()
    frame = (f'\x1b[?2004h\n{PREFIX}Now executing: [2] pget -c /remote/peer -o /stage/ -- 768.3 KiB/s\n'
             '[2] pget -c /remote/peer -o /stage/  -- 768.3 KiB/s\nsftp://user:@host/remote\n')
    assert len(parser.parse(frame)) == 1
    assert parser.last_census_complete is False
    assert parser.last_running_row_provenance is LftpRunningRowProvenance.UNAVAILABLE


@pytest.mark.parametrize('lead,rows,count', [
    (SUMMARY, RUNNING.replace('  --', '   --'), 2),
    (SUMMARY.replace('Now executing: ', 'Now executing:'), RUNNING, 2),
    (SUMMARY, RUNNING.splitlines(keepends=True)[0], 1),
    (SUMMARY.replace('/remote/second', '/remote/missing'), RUNNING, 2),
    (SUMMARY + f'-{SECOND} -- 9/20 (45%)\n', RUNNING, 2),
    (SUMMARY + 'Commands queued:\n1. mirror -c /remote/./second /local/second/\n', RUNNING, 3),
    (SUMMARY + 'Commands queued:\n2. mirror -c /remote/third /local/third\n', RUNNING, 3),
    (SUMMARY + 'Commands queued:\n1. ...\n', RUNNING, 2),
    (SUMMARY, RUNNING + '[9] unclassified /remote/second /local/second\n', 2),
    (SUMMARY, RUNNING + "\\mirror `subdirectory'\n[3] mirror -c /remote/Getting file list /local/second\n", 2),
])
def test_complete_summary_refuses_every_unaccounted_or_ambiguous_line(lead, rows, count):
    parser = LftpJobStatusParser()
    assert len(parser.parse(PREFIX + lead + rows)) == count
    assert parser.last_census_complete is False


@pytest.mark.parametrize('lead,rows,expected', [
    (SUMMARY, RUNNING, True),
    ('Queue is running.\n', RUNNING, True),
    (SUMMARY + 'Commands queued:\n3. mirror /remote/second /local/second\n', RUNNING, False),
    (SUMMARY + 'Commands queued:\n3. unsupported\n' + SECOND.replace('[2]', '-[4]') + '\n', RUNNING, False),
    (SUMMARY.replace('/remote/second', '/remote/other'), RUNNING, False),
    (SUMMARY + f'-{SECOND} -- 9/20 (45%)\n', RUNNING, False),
    (SUMMARY, RUNNING.splitlines(keepends=True)[0], False),
    (SUMMARY, RUNNING + f'{SECOND} -- 9/20 (45%)\n', False),
    (SUMMARY, RUNNING + '[3] unclassified /remote/second /local/second\n', False),
    (SUMMARY, RUNNING + "\\mirror `subdirectory'\n[3] mirror -c /remote/Getting file list /local/second\n", False),
    (SUMMARY, RUNNING.replace('\n', '\n\x1b[?2004h\n', 1), False),
])
def test_positive_running_rows_require_every_discard_to_be_explained(lead, rows, expected):
    parser = LftpJobStatusParser()
    parser.parse('\x1b[?2004h\n' + PREFIX + lead + rows)
    assert parser.last_census_complete is False
    assert parser.last_running_row_provenance is (
        LftpRunningRowProvenance.UNAMBIGUOUS if expected else LftpRunningRowProvenance.UNAVAILABLE
    )


def test_positive_running_provenance_belongs_to_the_exact_healthy_poll():
    from unittest.mock import MagicMock
    from tests.unittests.test_lftp.test_lftp import TestLftp
    backend = TestLftp._build_status_poll_test_lftp()
    backend._Lftp__job_status_parser = LftpJobStatusParser()
    backend._Lftp__run_command = MagicMock(return_value=PREFIX + SUMMARY + RUNNING)
    rows, healthy, census = backend._status_with_private_census()
    assert healthy is True and census is True
    assert backend._running_row_provenance(rows) is LftpRunningRowProvenance.UNAMBIGUOUS
    assert backend._running_row_provenance(list(rows)) is LftpRunningRowProvenance.UNAVAILABLE

    backend._Lftp__run_command.return_value = PREFIX + SUMMARY + RUNNING + '[3] unclassified\n'
    later, healthy, census = backend._status_with_private_census()
    assert healthy is True and census is False
    assert backend._running_row_provenance(rows) is LftpRunningRowProvenance.UNAVAILABLE
    assert backend._running_row_provenance(later) is LftpRunningRowProvenance.UNAVAILABLE


def test_single_complete_summary_cannot_survive_following_eof():
    import pexpect
    from unittest.mock import MagicMock
    from tests.unittests.test_lftp.test_lftp import TestLftp

    backend = TestLftp._build_status_poll_test_lftp()
    backend._Lftp__job_status_parser = LftpJobStatusParser()
    backend._Lftp__run_command = MagicMock(return_value=PREFIX + SINGLE)
    rows, healthy, census = backend._status_with_private_census()
    assert len(rows) == 1 and healthy is True and census is True
    backend._Lftp__run_command.side_effect = pexpect.EOF('closed prompt')
    later, healthy, census = backend._status_with_private_census()
    assert not later and healthy is False and census is False
    assert backend._running_row_provenance(rows) is LftpRunningRowProvenance.UNAVAILABLE


PGET_A = '[2] pget -c /remote/second -o /stage/'
PGET_B = '[3] pget -c "/remote/third file" -o /stage/'
PGET_LEAD = f'Now executing: {PGET_A} -- 2.5 MiB/s\n-{PGET_B} -- 900.1 KiB/s\n'
PGET_QUEUE = 'Commands queued:\n1. pget -c /remote/fourth -o /stage/\n'
PGET_ROWS = (f'{PGET_A}  -- 2.5 MiB/s\nsftp://user:@host/remote\n'
             f'{PGET_B}  -- 900.1 KiB/s\nsftp://user:@host/remote\n')


@pytest.mark.parametrize('queue', ['', PGET_QUEUE])
@pytest.mark.parametrize('connecting', [False, True])
def test_pget_slot_handoff_reports_complete_native_poll(queue, connecting):
    from unittest.mock import MagicMock
    from tests.unittests.test_lftp.test_lftp import TestLftp

    backend = TestLftp._build_status_poll_test_lftp()
    backend._Lftp__job_status_parser = LftpJobStatusParser()
    frame = PREFIX + PGET_LEAD + queue + PGET_ROWS
    if connecting:
        frame = frame.replace(' -- 900.1 KiB/s', '')
    backend._Lftp__run_command = MagicMock(return_value=frame)
    poll = backend.poll_transfers()
    assert poll.healthy and poll.complete
    assert [row.name for row in poll.statuses] == (['fourth'] if queue else []) + ['second', 'third file']
    assert len(poll.rows) == len(poll.statuses)


def test_parallel_pget_matches_segment_details_with_bracketed_filename():
    parser = LftpJobStatusParser()
    frame = (PREFIX + PGET_LEAD + PGET_ROWS +
             "`/remote/third file', got 10 of 20 (50%) 1K/s eta:1s\n"
             "\\chunk 0-19\n`/remote/third file' at 10 (50%) [Receiving data]\n")
    assert len(parser.parse(frame.replace('third file', '[123] third file'))) == 2
    assert parser.last_census_complete


@pytest.mark.parametrize('lead,queue,rows', [
    (PGET_LEAD, '', PGET_ROWS.split(PGET_B)[0]),
    (PGET_LEAD.replace('900.1', '900.2'), '', PGET_ROWS),
    (PGET_LEAD.replace('third file', 'other'), '', PGET_ROWS),
    (PGET_LEAD.replace(PGET_B, PGET_A), '', PGET_ROWS),
    (PGET_LEAD, '', PGET_ROWS.replace('[3]', '[2]')),
    (PGET_LEAD, '', PGET_ROWS.replace('  --', '   --')),
    (PGET_LEAD, '', PGET_ROWS + 'unrecognized detail\n'),
    (PGET_LEAD, '', PGET_ROWS + '\x1b[?2004h\n'),
    (PGET_LEAD, PGET_QUEUE.replace('fourth', 'second'), PGET_ROWS),
    (PGET_LEAD, PGET_QUEUE.replace('fourth', './second'), PGET_ROWS),
    (PGET_LEAD, PGET_QUEUE.replace('fourth', 'nested/second'), PGET_ROWS),
    (PGET_LEAD, PGET_QUEUE.replace('/stage/', 'stage/'), PGET_ROWS),
    (PGET_LEAD, PGET_QUEUE.replace('-c', '-x'), PGET_ROWS),
    (PGET_LEAD, PGET_QUEUE.replace('pget', 'get'), PGET_ROWS),
    (PGET_LEAD.replace('[3]', '[0]'), '', PGET_ROWS.replace('[3]', '[0]')),
    (PGET_LEAD.replace('KiB/s', 'oops/'), '', PGET_ROWS.replace('KiB/s', 'oops/')),
    (PGET_LEAD, PGET_QUEUE.replace('1.', '2.'), PGET_ROWS),
    (PGET_LEAD, PGET_QUEUE + '2. ...\n', PGET_ROWS),
    (PGET_LEAD.replace('/remote/', 'remote/'), '', PGET_ROWS.replace('/remote/', 'remote/')),
])
def test_ambiguous_pget_handoff_cannot_retire_missing_jobs(lead, queue, rows):
    parser = LftpJobStatusParser()
    parser.parse(PREFIX + lead + queue + rows)
    assert parser.last_census_complete is False
    assert parser.last_running_row_provenance is LftpRunningRowProvenance.UNAVAILABLE


@pytest.mark.parametrize('lead,rows', [
    (PGET_LEAD, PGET_ROWS + 'cd /remote [4] pget -c /remote/fourth -o /stage/\n'),
    (PGET_LEAD, PGET_ROWS + 'Getting file list [4] pget -c /remote/fourth -o /stage/\n'),
    (PGET_LEAD + PGET_QUEUE + 'cd /remote [4] pget -c /remote/fourth -o /stage/\n', PGET_ROWS),
    (PGET_LEAD, PGET_ROWS.replace('@host/', '@other/', 1)),
    (PGET_LEAD, PGET_ROWS + "\\chunk 0-22\n`unrelated' at 0 [Connecting...]\n"),
    (PGET_LEAD, PGET_ROWS + "`/remote/third file', got 10 of 20 (50%) [4] pget -c /remote/a -o /stage/\n"),
    (PGET_LEAD.replace(PGET_B, '[3] pget -c //remote/second -o /other/'),
     PGET_ROWS.replace(PGET_B, '[3] pget -c //remote/second -o /other/')),
])
def test_parallel_pget_unaccounted_detail_cannot_certify_absence(lead, rows):
    from unittest.mock import MagicMock
    from tests.unittests.test_lftp.test_lftp import TestLftp

    backend = TestLftp._build_status_poll_test_lftp()
    backend._Lftp__job_status_parser = LftpJobStatusParser()
    backend._Lftp__run_command = MagicMock(return_value=PREFIX + lead + rows)
    poll = backend.poll_transfers()
    assert poll.healthy and len(poll.statuses) >= 2
    assert not poll.complete and not poll.positive and not poll.rows


FOLDER = '[3] mirror -c /remote/folder /stage/'
FOLDER_SUMMARY = FOLDER + ' -- 5M/20M (25%) 900.1 KiB/s'
FOLDER_ROW = FOLDER + '  -- 5M/20M (25%) 900.1 KiB/s\n'
FOLDER_CHILD = "\\transfer `item.bin'\n`item.bin' at 10 (50%) [Receiving data]\n"
FILE_SUMMARY = PGET_A + ' -- 2.5 MiB/s'
FILE_ROW = PGET_A + '  -- 2.5 MiB/s\nsftp://user:@host/remote\n'
MIXED = f'Now executing: {FILE_SUMMARY}\n-{FOLDER_SUMMARY}\n'


def mixed_poll(body):
    from unittest.mock import MagicMock
    from tests.unittests.test_lftp.test_lftp import TestLftp

    backend = TestLftp._build_status_poll_test_lftp()
    backend._Lftp__job_status_parser = LftpJobStatusParser()
    backend._Lftp__run_command = MagicMock(return_value=PREFIX + body)
    return backend.poll_transfers()


@pytest.mark.parametrize('lead,rows,queue', [
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD, PGET_QUEUE),
    (f'Now executing: {FOLDER_SUMMARY}\n-{FILE_SUMMARY}\n', FOLDER_ROW + FOLDER_CHILD + FILE_ROW, ''),
    (PGET_LEAD, PGET_ROWS, 'Commands queued:\n1. mirror -c /remote/folder /stage/\n'),
    (MIXED.replace('/remote/folder', '"/remote/a folder"'),
     FILE_ROW + FOLDER_ROW.replace('/remote/folder', '"/remote/a folder"')
     + FOLDER_CHILD.replace('item.bin', 'nested/sub dir/item.bin', 1), ''),
])
def test_mixed_poll_allows_retirement_of_only_the_missing_owner(lead, rows, queue):
    from controller.completion_retirement import CompletionRetirement
    from controller.transfer_poll import RunningOwners

    poll = mixed_poll(lead + queue + rows)
    assert poll.healthy and poll.complete and len(poll.rows) == 2 + bool(queue)
    missing = ('former', None, None)
    previous = {missing, ('second', None, None)}
    owners = RunningOwners.compare(poll.statuses, poll.statuses, previous)
    retirement = CompletionRetirement(previous, owners.continuing)
    assert retirement.missing == {missing}
    assert len(owners.continuing) == 2


@pytest.mark.parametrize('lead,rows', [
    (MIXED, FILE_ROW),
    (MIXED + '-' + FOLDER_SUMMARY + '\n', FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_ROW + FOLDER_CHILD),
    (MIXED.replace('900.1', '900.2'), FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
    (MIXED.replace('[3]', '[2]'), FILE_ROW + FOLDER_ROW.replace('[3]', '[2]') + FOLDER_CHILD),
    (MIXED.replace('/folder', '/second'), FILE_ROW + FOLDER_ROW.replace('/folder', '/second') + FOLDER_CHILD),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD + 'cd /remote [4] pget -c /x -o /stage/\n'),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD.replace('\\transfer', '[4] ignored \\transfer')),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD.replace('Receiving data', '[4] pget -c /x -o /stage/')),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD.replace('item.bin', '../item.bin', 1)),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD.splitlines(keepends=True)[0]),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD + FOLDER_CHILD),
    (MIXED + PGET_QUEUE.replace('fourth', 'folder'), FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
    (MIXED + PGET_QUEUE.replace('1.', '2.'), FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
    (MIXED, FILE_ROW.replace('@host', '@other') + FOLDER_ROW + FOLDER_CHILD),
    (MIXED + PGET_QUEUE.replace('fourth', 'folder/sub'), FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
    (MIXED + 'Commands queued:\n1. mirror -x /remote/other /stage/\n', FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
    (MIXED + 'Commands queued:\n1. mirror -c remote/other /stage/\n', FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
    (MIXED, FILE_ROW + FOLDER_ROW),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD + '\x1b[?2004h\n'),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD.replace('item.bin', '[4] pget -c /remote/item.bin', 1)),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD + 'unknown detail\n'),
])
def test_mixed_poll_rejects_unaccounted_ownership(lead, rows):
    poll = mixed_poll(lead + rows)
    assert not poll.complete and not poll.positive and not poll.rows


SEGMENT_CHILD = "\\transfer `sub/item.bin'\n`item.bin', got 10 of 40 (25%) 1K/s eta:1s\n"
FIRST_SEGMENT = "\\chunk 0-10\n`item.bin' at 4 (40%) [Receiving data]\n"
LAST_SEGMENT = "\\chunk 30-39\n`item.bin' at 33 (30%) [Receiving data]\n"
MIDDLE_SEGMENT = "\\chunk 10-19\n`item.bin' at 12 (20%) [Connecting...]\n"


@pytest.mark.parametrize('chunks', [
    FIRST_SEGMENT + LAST_SEGMENT + MIDDLE_SEGMENT,
    LAST_SEGMENT + MIDDLE_SEGMENT,
    FIRST_SEGMENT,
    FIRST_SEGMENT.replace(' [Receiving data]', ''),
    FIRST_SEGMENT.replace('[Receiving data]', '700.3K/s eta:12s'),
])
def test_mixed_poll_accepts_remaining_mirror_segments_for_each_child(chunks):
    first = SEGMENT_CHILD + chunks
    second = first.replace('item.bin', 'other.bin')
    poll = mixed_poll(MIXED + FILE_ROW + FOLDER_ROW + first + second)
    assert poll.complete and poll.positive and len(poll.rows) == 2


@pytest.mark.parametrize('child', [
    FIRST_SEGMENT + SEGMENT_CHILD,
    FOLDER_CHILD + FIRST_SEGMENT,
    SEGMENT_CHILD + FIRST_SEGMENT.replace('item.bin', 'other.bin'),
    SEGMENT_CHILD + FIRST_SEGMENT + LAST_SEGMENT.splitlines()[0] + '\n',
    SEGMENT_CHILD + FIRST_SEGMENT + FIRST_SEGMENT,
    SEGMENT_CHILD + LAST_SEGMENT + FIRST_SEGMENT,
    SEGMENT_CHILD + MIDDLE_SEGMENT + LAST_SEGMENT,
    SEGMENT_CHILD + LAST_SEGMENT + MIDDLE_SEGMENT.replace('10-19', '10-30'),
    SEGMENT_CHILD + FIRST_SEGMENT.replace('0-10', '7-5'),
    SEGMENT_CHILD + FIRST_SEGMENT.replace('0-10', '0-40'),
    SEGMENT_CHILD + FIRST_SEGMENT.replace('0-10', '0'),
    SEGMENT_CHILD + FIRST_SEGMENT.replace('at 4', 'at 11'),
    SEGMENT_CHILD + FIRST_SEGMENT.replace('[Receiving data]', '700K/s eta:12s [4] pget -c /x -o /stage/'),
    SEGMENT_CHILD + FIRST_SEGMENT.replace('Receiving data', '[4] pget -c /remote/other -o /stage/'),
    SEGMENT_CHILD + FIRST_SEGMENT.replace('Receiving data', 'Receiving data] junk [4]'),
    SEGMENT_CHILD + LAST_SEGMENT.replace('at 33', 'at 29'),
    SEGMENT_CHILD + FIRST_SEGMENT + SEGMENT_CHILD.replace('item.bin', 'different.bin') + LAST_SEGMENT,
    SEGMENT_CHILD + FIRST_SEGMENT + FOLDER_ROW.replace('[3]', '[4]') + LAST_SEGMENT,
])
def test_unbound_mirror_segments_never_confirm_absence(child):
    poll = mixed_poll(MIXED + FILE_ROW + FOLDER_ROW + child)
    assert not poll.complete and not poll.positive and not poll.rows


@pytest.mark.parametrize('lead,rows', [
    (f'Now executing: {FILE_SUMMARY}\n', FILE_ROW),
    (PGET_LEAD, PGET_ROWS),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
])
def test_verified_pget_directory_excludes_rate_at_the_native_poll_boundary(lead, rows):
    body = (lead + rows).replace('/remote/second', '"/remote/other  -- file.bin"')
    first = mixed_poll(body)
    later = mixed_poll(body.replace('2.5 MiB/s', '3.2 MiB/s'))
    for poll in (first, later):
        assert poll.complete and poll.positive
        assert poll.statuses[0].name == 'other  -- file.bin'
        assert all(row.local_path == '/stage/' for row in poll.statuses)
        assert all(row[3] == '/stage/' for row in poll.rows)
    assert first.rows == later.rows


@pytest.mark.parametrize('lead,rows', [
    (f'Now executing: {FILE_SUMMARY.replace("2.5", "2.6")}\n', FILE_ROW),
    (f'Now executing: {FILE_SUMMARY.replace("/stage/", "/other/")}\n', FILE_ROW),
    (f'Now executing: {FILE_SUMMARY}\n', FILE_ROW.replace('@host/', '@other/')),
    (f'Now executing: {FILE_SUMMARY}\n', FILE_ROW + 'cd /remote [4] pget -c /x -o /stage/\n'),
    (f'Now executing: {FILE_SUMMARY}\n' + PGET_QUEUE, FILE_ROW),
    ('Queue is running.\n', FILE_ROW),
    (PGET_LEAD.replace('900.1', '999.9'), PGET_ROWS),
    (PGET_LEAD, PGET_ROWS.replace('third file', 'other file')),
    (PGET_LEAD + PGET_QUEUE.replace('fourth', 'second'), PGET_ROWS),
])
def test_unverified_pget_directory_remains_literal(lead, rows):
    poll = mixed_poll(lead + rows)
    row, = [r for r in poll.statuses if r.name == 'second' and r.id == 2]
    assert row.local_path == '/stage/  -- 2.5 MiB/s'


def test_rate_like_path_text_is_not_a_verified_directory_suffix():
    literal = FILE_ROW.splitlines()[0]
    poll = mixed_poll(f'Now executing: {literal}\n' + FILE_ROW)
    assert poll.statuses[0].local_path == '/stage/  -- 2.5 MiB/s'


def _terse_segment_listing(eta, *, folder, single=False):
    detail = FIRST_SEGMENT.replace('[Receiving data]', f'248b/s eta:{eta}')
    if folder:
        rows = FOLDER_ROW + SEGMENT_CHILD + detail
        if single:
            return f'Now executing: {FOLDER_SUMMARY}\n' + rows
        return MIXED + PGET_QUEUE + FILE_ROW + rows
    rows = FILE_ROW + detail.replace('item.bin', '/remote/second')
    if single:
        return f'Now executing: {FILE_SUMMARY}\n' + rows
    return MIXED + PGET_QUEUE + rows + FOLDER_ROW + FOLDER_CHILD


@pytest.mark.parametrize('folder', [True, False])
@pytest.mark.parametrize('single', [False, True])
@pytest.mark.parametrize('eta', ['0s', '23m', '23h', '23h1m', '1h11m', '59m59s', '1d', '1d2h3m4s'])
def test_terse_segment_time_keeps_native_owners_and_counters(folder, single, eta):
    poll = mixed_poll(_terse_segment_listing(eta, folder=folder, single=single))
    control = mixed_poll(_terse_segment_listing('23s', folder=folder, single=single))
    assert poll.healthy and poll.complete and poll.positive
    assert len(poll.rows) == (1 if single else 3)
    assert poll.rows == control.rows
    assert poll.statuses == control.statuses


@pytest.mark.parametrize('folder', [True, False])
@pytest.mark.parametrize('eta', [
    '', 'h', '1hm', '1h2', '1h2h', '1s2m', '1m2h', '1.2h', '-1h', '1w', '1h 2m', '1h11m junk',
    '23h [4] pget -c /remote/other -o /stage/', '23h1m 2. mirror -c /remote/missing /stage/',
])
def test_terse_mixed_segment_time_rejects_missing_or_ambiguous_units(folder, eta):
    poll = mixed_poll(_terse_segment_listing(eta, folder=folder))
    assert poll.healthy and len(poll.statuses) == 3
    assert not poll.complete and not poll.positive and not poll.rows


@pytest.mark.parametrize('before,after', [
    ('0-10', '0-41'), ('at 4', 'at 11'), ("`item.bin' at", "`other.bin' at"),
    ('1. pget', '2. pget'), ('900.1 KiB/s', '900.2 KiB/s'),
])
def test_long_segment_time_never_overrides_other_census_checks(before, after):
    frame = _terse_segment_listing('1h11m', folder=True)
    assert before in frame
    poll = mixed_poll(frame.replace(before, after, 1))
    assert not poll.complete and not poll.positive and not poll.rows


@pytest.mark.parametrize('lead,rows,expected', [
    (PGET_LEAD, PGET_ROWS, None),
    (PGET_LEAD, PGET_ROWS.replace('@host', '@other'), 'title_endpoint_mismatch'),
    (PGET_LEAD, PGET_ROWS + '\x1b[?2004h\n', 'title_terminal_control'),
    (PGET_LEAD, PGET_ROWS + "\\chunk 1-30\n`/remote/different' at 10 (5%) [Receiving data]\n",
     'title_pget_segment'),
    (PGET_LEAD, PGET_ROWS + "`/remote/third file', got 10 of 20 (50%) [4] pget -c /x -o /stage/\n",
     'title_pget_progress'),
    (PGET_LEAD + PGET_QUEUE + 'cd /remote\n', PGET_ROWS, 'title_queue_cd'),
    (PGET_LEAD + PGET_QUEUE + 'cd /remote [4] pget -c /other -o /stage/\n', PGET_ROWS, 'title_queue_cd'),
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD + FOLDER_CHILD, 'title_mirror_child'),
    (MIXED, FILE_ROW + FOLDER_ROW + SEGMENT_CHILD + FIRST_SEGMENT * 2, 'title_mirror_segment'),
])
def test_parallel_context_observation_does_not_change_membership(lead, rows, expected):
    from common import native_poll

    event = {}
    plain = mixed_poll(lead + rows)
    measured = native_poll.measure(lambda: mixed_poll(lead + rows), event)
    assert measured.healthy and plain.healthy
    assert measured.complete is plain.complete is (expected is None)
    assert measured.positive is plain.positive is (expected is None)
    assert len(measured.statuses) == len(plain.statuses) >= 2
    if expected == 'title_queue_cd':
        # These two refusals share a category but fail different checks.
        suffix = 'command' if lead.endswith('cd /remote\n') else 'path'
        expected = f'{expected}_after_last_{suffix}'
    assert event.get('reason') == expected
    assert '/remote' not in repr(event)


# The first command queued after SFTP learns its home carries the cwd.
# It can be either the first or the last of two queued commands.
CD = "cd /remote\n"
CD_QUEUE = "Commands queued:\n" + CD + "1. pget -c /remote/fourth -o /stage/\n"
EARLY_QUEUE = ('Commands queued:\n1. pget -c "/remote/spaced file" -o /stage/\n'
               + CD + "2. pget -c /remote/fourth -o /stage/\n")


BOTH_QUEUED = EARLY_QUEUE.replace(CD, "").replace("1. pget", CD + "1. pget")
TWO_PLAIN = CD_QUEUE + "2. pget -c /remote/next -o /stage/\n"


@pytest.mark.parametrize("queue", [EARLY_QUEUE, CD_QUEUE, BOTH_QUEUED])
def test_session_directory_keeps_verified_parallel_pgets_authoritative(queue):
    from controller.completion_retirement import CompletionRetirement
    from controller.transfer_poll import RunningOwners

    poll = mixed_poll(PGET_LEAD + queue + PGET_ROWS)
    assert poll.healthy and poll.complete and poll.positive
    expected = (["spaced file"] if queue != CD_QUEUE else []) + ["fourth", "second", "third file"]
    assert [row.name for row in poll.statuses] == expected
    assert len(poll.rows) == len(expected)
    assert all(row.local_path == "/stage/" for row in poll.statuses)
    missing = ("former", None, None)
    previous = {missing, ("second", None, None)}
    owners = RunningOwners.compare(poll.statuses, poll.statuses, previous)
    assert CompletionRetirement(previous, owners.continuing).missing == {missing}


@pytest.mark.parametrize("cwd", [
    "cd /other", "cd /remote/", "cd /remote/.", "cd //remote", "cd /x/../remote",
    "cd remote", "cd '/remote'", "cd  /remote", "cd /remote; queue stop", "cd /remote && get /other",
    "cd /remote [4] pget -c /x -o /stage/", "cd /remote\ncd /remote", "cd /remote\x1b[0m",
])
def test_queue_directory_must_be_one_exact_session_path(cwd):
    poll = mixed_poll(PGET_LEAD + CD_QUEUE.replace(CD, cwd + "\n") + PGET_ROWS)
    assert poll.healthy and len(poll.statuses) == 3
    assert not poll.complete and not poll.positive and not poll.rows


@pytest.mark.parametrize("lead,queue,rows", [
    (PGET_LEAD, PGET_QUEUE + CD, PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("1.", "2."), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("/remote/fourth", "fourth"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("fourth", "fourth extra"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("fourth", "fourth -o /other"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("fourth", "fourth [8] get"), PGET_ROWS),
    (PGET_LEAD, TWO_PLAIN, PGET_ROWS),
    (PGET_LEAD, BOTH_QUEUED + "3. pget -c /remote/next -o /stage/\n", PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("/remote/fourth", "/other/fourth"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("/remote/fourth", "/remote/second"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("/remote/fourth", "/remote/fourth;get"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("/remote/fourth", "/remote/../remote/fourth"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("/stage/", "/elsewhere/"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("/stage/", "stage/"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("pget", "get"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE.replace("pget -c /remote/fourth -o", "mirror -c /remote/fourth"), PGET_ROWS),
    (PGET_LEAD, CD_QUEUE, PGET_ROWS.replace("@host", "@other", 1)),
    (PGET_LEAD, CD_QUEUE, PGET_ROWS.replace("@host/remote", "@host/elsewhere", 1)),
    (PGET_LEAD, CD_QUEUE, PGET_ROWS.replace("900.1", "900.2")),
    (PGET_LEAD, CD_QUEUE, PGET_ROWS.split(PGET_B)[0]),
    (MIXED, CD_QUEUE, FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
    (f"Now executing: {PGET_A}\n", CD_QUEUE, PGET_A + "\nsftp://user:@host/remote\n"),
])
def test_queue_directory_never_proves_mixed_or_ambiguous_jobs(lead, queue, rows):
    if queue == TWO_PLAIN:
        # The second absolute PGET is a valid sibling. Changing only its
        # transfer kind must remove authority for the whole listing.
        verified = mixed_poll(lead + queue + rows)
        assert verified.healthy and verified.complete and verified.positive
        assert [row.name for row in verified.statuses] == ["fourth", "next", "second", "third file"]
        assert len(verified.rows) == 4 and all(row.local_path == "/stage/" for row in verified.statuses)
        queue = queue.replace("2. pget", "2. get")
    poll = mixed_poll(lead + queue + rows)
    assert poll.healthy and not poll.complete and not poll.positive and not poll.rows


def test_queue_session_directory_is_independent_of_absolute_sibling_paths():
    parser = LftpJobStatusParser()
    frame = (PREFIX + PGET_LEAD + EARLY_QUEUE + PGET_ROWS).replace(
        "@host/remote", "@host/home/user").replace("cd /remote", "cd /home/user")
    assert len(parser.parse(frame)) == 4 and parser.last_census_complete
    for changed in (
        frame.replace("@host/home/user", "@host/home/other", 1),
        frame.replace("@host)", "@different)"),
        frame.replace("@host", "@host;extra"),
        frame.replace("cd /home/user", "cd /remote"),
        frame.replace("cd /home/user", "cd /home/user; get other"),
    ):
        assert len(parser.parse(changed)) == 4
        assert not parser.last_census_complete
        assert parser.last_running_row_provenance is LftpRunningRowProvenance.UNAVAILABLE


@pytest.mark.parametrize("queue,reason", [
    (BOTH_QUEUED.replace("cd /remote", "cd /elsewhere"), "title_queue_cd_first_two_session"),
    (BOTH_QUEUED.replace("cd /remote", "cd /remote; get /other"), "title_queue_cd_first_two_path"),
    (BOTH_QUEUED.replace("2. pget", CD + "2. pget"), "title_queue_cd_first_two_multiple"),
    (BOTH_QUEUED.replace("/remote/fourth", "/other/fourth"), "title_queue_cd_first_two_target"),
    (BOTH_QUEUED.replace("/remote/fourth", "fourth"), "title_source"),
    (BOTH_QUEUED.replace("fourth", "second"), "title_collision"),
    (BOTH_QUEUED.replace("fourth", "spaced file").replace("/remote/spaced file -o", '"/remote/spaced file" -o'),
     "duplicate_paths"),
    (EARLY_QUEUE.replace("cd /remote", "cd /elsewhere"), "title_queue_cd_last_two_session"),
    (CD_QUEUE.replace("cd /remote", "cd /elsewhere"), "title_queue_cd_only_session"),
    (BOTH_QUEUED.replace("fourth", "fourth;exit"), "title_queue_cd_first_two_target"),
    (BOTH_QUEUED.replace("fourth", "fourth [8] get"), "title_queue_cd_first_two_target"),
    (BOTH_QUEUED.replace("2. pget", "2. get"), "title_queue_cd_first_two_jobs"),
    (BOTH_QUEUED.replace("2. pget -c /remote/fourth -o", "2. mirror -c /remote/fourth"),
     "title_queue_cd_first_two_jobs"),
    (BOTH_QUEUED.replace("2. pget", "3. pget"), "queue_sequence"),
    (BOTH_QUEUED.replace("fourth -o /stage/", "fourth -o /different/"), "title_queue_cd_first_two_target"),
    (BOTH_QUEUED.replace("1. pget", "1. get"), "title_queue_cd_first_two_command"),
    (BOTH_QUEUED + "3. pget -c /remote/next -o /stage/\n", "title_queue_cd_first_many_layout"),
])
def test_first_directory_does_not_authorize_an_unbound_second_command(queue, reason):
    from common import native_poll

    event = {}
    observed = native_poll.measure(lambda: mixed_poll(PGET_LEAD + queue + PGET_ROWS), event)
    plain = mixed_poll(PGET_LEAD + queue + PGET_ROWS)
    for poll in (plain, observed):
        assert poll.healthy and not poll.complete and not poll.positive and not poll.rows
    assert event.get("reason") == reason


@pytest.mark.parametrize("lead,rows", [
    (MIXED, FILE_ROW + FOLDER_ROW + FOLDER_CHILD),
    (PGET_LEAD, PGET_ROWS.replace("@host", "@other", 1)),
    (PGET_LEAD, PGET_ROWS.replace("@host/remote", "@host/other", 1)),
    (PGET_LEAD, PGET_ROWS.replace("900.1", "900.2")),
    (PGET_LEAD, PGET_ROWS + "unclassified detail\n"),
])
def test_first_directory_keeps_every_running_title_check(lead, rows):
    poll = mixed_poll(lead + BOTH_QUEUED + rows)
    assert poll.healthy and not poll.complete and not poll.positive and not poll.rows
