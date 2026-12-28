"""Controller tests. No agent, live request or real checkpoint."""
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from tools import wwdm as app


class ControllerTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.output = StringIO()
        ctx = redirect_stdout(self.output)
        ctx.__enter__()
        self.addCleanup(ctx.__exit__, None, None, None)
        state = patch.multiple(app, ROOT=self.root, HOME=self.root, TASK='005',
                               PROFILE=app.load_profile('005'), config=app.Settings(),
                               QA='tests/acceptance/task005_test.go')
        state.start()
        self.addCleanup(state.stop)

    def test_workflows(self):
        self.assertTrue({'002', '003', '004', '005'} <= set(app.task_ids()))
        self.assertFalse(app.load_profile('002').allows('internal/storage/x.go'))
        legacy = app.load_profile('003')
        self.assertTrue(legacy.allows('internal/storage/x.go'))
        self.assertTrue(legacy.allows('Dockerfile'))
        self.assertIn('TestLocalReplay003', legacy.prompt('003'))
        self.assertIsNone(app.load_profile('004'))
        with patch.multiple(app, TASK='004', PROFILE=None, QA='reports/pilot.md'):
            self.assertTrue(app.allowed_change('reports/pilot.md', False))
            self.assertFalse(app.allowed_change('cmd/collector/x.go', False))

    def test_independent_scopes(self):
        self.assertTrue(app.allowed_change('internal/storage/x.go', False))
        for path in ['internal/storage2/x.go', 'internal/storage/../collector/x.go',
                     'internal/collector/x.go', 'Dockerfile', 'tools/wwdm.py', app.QA]:
            self.assertFalse(app.allowed_change(path, False), path)
        self.assertTrue(app.allowed_change(app.QA, True))
        self.assertFalse(app.allowed_change('internal/storage/x.go', True))
        self.assertIn('NOT RUN', app.common())
        self.assertIn('F005', app.PROFILE.qa_focus)
        self.assertNotIn('TestLocalReplay003', app.PROFILE.prompt('005'))

    def test_new_offline_task_and_invalid_profiles(self):
        data = app.asdict(app.PROFILE)
        with patch.object(app, 'PROFILE_DIR', self.root):
            path = self.root / '099.json'
            path.write_text(json.dumps(data))
            self.assertIn('099', app.task_ids())
            self.assertIn('TASK-099', app.load_profile('099').prompt('099'))
            for bad in [dict(live=True), dict(go_dirs=['internal/../tests']),
                        dict(extra_files=['.env']), dict(requires=['/etc/passwd']),
                        dict(implementation=[])]:
                path.write_text(json.dumps({**data, **bad}))
                with self.assertRaises(RuntimeError):
                    app.load_profile('099')

    def test_preflight_uses_declared_inputs(self):
        for name in ('AGENTS.md', 'CLAUDE.md', 'GEMINI.md', 'go.mod', 'cmd/collector',
                     'tasks/TASK-005.md', *app.PROFILE.requires):
            target = self.root / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.touch()
        with patch.object(app, 'clean', return_value=True), patch.object(app, 'call'), \
                patch.object(app.shutil, 'which', return_value='tool'), \
                patch.object(app, 'offline', return_value=(0, 'go version go1.22')):
            app.preflight()
            (self.root / 'tests/acceptance/task003_test.go').unlink()
            with self.assertRaisesRegex(RuntimeError, 'task003_test'):
                app.preflight()

    def test_checkpoint_and_no_pilot(self):
        store = {}
        def save(key, value):
            store[key] = value
            return value
        with patch.object(app, 'get', store.get), patch.object(app, 'save', save), \
                patch.object(app, 'preflight'), patch.object(app, 'clone'), \
                patch.object(app, 'head', return_value='abc'), patch.object(app, 'git', return_value='branch'), \
                patch.object(app, 'clean', return_value=True), patch.object(app, 'execute') as execute, \
                patch.object(app, 'offline', return_value=(0, 'pass')), \
                patch.object(app, 'pilot', side_effect=AssertionError), \
                patch.object(app, 'inputs', side_effect=AssertionError):
            app.dispatch('run')
            execute.assert_called_once_with('abc', [], None)
            self.assertEqual(store['go-profile'], app.asdict(app.PROFILE))
            app.dispatch('resume')
            self.assertEqual(execute.call_count, 2)
            store['go-profile']['go_dirs'] = []
            for op in ('resume', 'apply'):
                with self.assertRaisesRegex(RuntimeError, 'checkpoint'):
                    app.dispatch(op)

    def test_go_qa_gate(self):
        path = self.root / app.QA
        path.parent.mkdir(parents=True)
        path.touch()
        for output, passed in [('--- PASS: TestTask005Case', True),
                               ('--- PASS: TestTask003Case', False),
                               ('--- PASS: TestTask005Case\n--- SKIP: TestTask005Other', False)]:
            with patch.object(app, 'offline', return_value=(0, output)) as run:
                self.assertEqual(app.testing(self.root, 'qa')[0], passed)
                self.assertIn('^TestTask005', run.call_args_list[0].args[1])
                self.assertEqual(run.call_count, 4 if passed else 1)


if __name__ == '__main__':
    unittest.main()
