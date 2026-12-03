"""Selected completion rollback witness through finalized production recorder."""
import json
from unittest.mock import MagicMock, patch

import pytest
from common.breadcrumb_trace import BreadcrumbTraceCollector, opaque_trace_correlation
from controller import Controller, ControllerPersist
from model import ModelFile
import tests.unittests.test_controller.test_controller as controller_fixture


def _root(name, state, pair='pair-a'):
    file = ModelFile(name, True)
    file.path_pair_id = pair
    file.state = state
    file.local_size = 42
    file.remote_size = 100
    return file


@pytest.mark.parametrize('mode', ['enabled', 'disabled', 'missing', 'selector_failure'])
def test_selected_downloaded_rollback_finalized(mode, tmp_path):
    selected = ModelFile.build_file_id('selected', 'pair-a')
    env = {'SEEDSYNC_PRIVATE_STATUS_JOIN_DIR': str(tmp_path),
           'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '0' if mode == 'disabled' else '1',
           'SEEDSYNC_PRIVATE_STATUS_JOIN_FILE_ID': '' if mode == 'missing' else selected}
    trace = BreadcrumbTraceCollector(lambda: True, durable_enabled=True, durable_path=str(tmp_path),
                                     policy={'default': 'off', 'rules': {'completion.gate': 'info'}})
    context = controller_fixture.TestController()._make_startup_context(local_path='/local')
    context.breadcrumb_trace = trace
    with patch.dict('os.environ', env), patch('controller.controller.create_transfer_backend', return_value=MagicMock()):
        controller = Controller(context, ControllerPersist())
        model = controller._Controller__model
        with patch('controller.model_updater._private_terminal_target',
                   side_effect=RuntimeError('unavailable') if mode == 'selector_failure' else None,
                   wraps=None if mode == 'selector_failure' else __import__(
                       'controller.model_updater', fromlist=['_private_terminal_target'])._private_terminal_target):
            model.add_file(_root('selected', ModelFile.State.DOWNLOADED))
            model.add_file(_root('other', ModelFile.State.DOWNLOADED))
            model.add_file(_root('selected', ModelFile.State.DOWNLOADED, 'pair-b'))
            model.add_file(_root('active', ModelFile.State.DOWNLOADING))
            for name in ('selected', 'other', 'active'):
                model.update_file(_root(name, ModelFile.State.DEFAULT))
                assert model.published_file(ModelFile.build_file_id(name, 'pair-a')).state == ModelFile.State.DEFAULT
            model.update_file(_root('selected', ModelFile.State.DEFAULT, 'pair-b'))
            assert model.published_file(ModelFile.build_file_id('selected', 'pair-b')).state == ModelFile.State.DEFAULT
        assert trace.flush_durable(2)
        trace.close()
    rows = [json.loads(line) for line in (tmp_path / 'breadcrumbs.jsonl').read_text(encoding='utf-8').splitlines()]
    rollbacks = [row for row in rows if row.get('details', {}).get('reason') == 'published_state_rollback']
    selected_events = [row for row in rollbacks if row['details']['root_correlation'] == opaque_trace_correlation(selected)]
    assert len(selected_events) == (1 if mode == 'enabled' else 0)
    assert len(rollbacks) == (2 if mode == 'enabled' else 1)
    if selected_events:
        snapshot = selected_events[0]['details']['publication_snapshot']
        assert (snapshot['before_state'], snapshot['after_state']) == ('downloaded', 'default')
    assert 'selected' not in json.dumps(rollbacks)
    assert 'other' not in json.dumps(rollbacks)


@pytest.mark.parametrize('failure', ['gate', 'recorder'])
def test_selected_witness_failure_does_not_change_publication(failure):
    from model import Model
    model = Model()
    def broken(*_args):
        raise RuntimeError('synthetic diagnostic failure')
    gate = broken if failure == 'gate' else lambda _level: True
    recorder = broken if failure == 'recorder' else MagicMock()
    model.set_completion_provenance_diagnostics(gate, recorder)
    selected = ModelFile.build_file_id('selected', 'pair-a')
    with patch.dict('os.environ', {'SEEDSYNC_PRIVATE_TERMINAL_JOIN': '1'}), \
            patch('controller.model_updater._private_terminal_target',
                  return_value=(selected, 'pair-a', 'selected')):
        model.add_file(_root('selected', ModelFile.State.DOWNLOADED))
        model.update_file(_root('selected', ModelFile.State.DEFAULT))
    assert model.published_file(selected).state == ModelFile.State.DEFAULT
