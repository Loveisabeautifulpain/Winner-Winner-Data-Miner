"""Controller tests. No agent, live request or real checkpoint."""
import hashlib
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

    def test_imported_workspace_pins_local_files(self):
        file = self.root / 'new.go'
        file.write_text('original')
        def git_result(root, command, *args, **kwargs):
            return b'?? new.go\0' if command == 'status' else 'fixed'
        with patch.object(app, 'git', git_result):
            snapshot = app.workspace_snapshot()
            with patch.object(app, 'imported_workspace', snapshot):
                self.assertTrue(app.workspace_ready())
                file.write_text('modified')
                self.assertFalse(app.workspace_ready())
                file.unlink()
                with self.assertRaises(RuntimeError):
                    app.workspace_ready()

    def test_imported_resume_preserves_source_baseline(self):
        profile = app.asdict(app.PROFILE)
        source = dict(profile, implementation=['original'])
        store = {'base': 'target', 'branch': 'topic', 'baseline': True, 'go-profile': source,
                 'r4-suite': [str(self.root / 'qa'), 'sha'],
                 'imported-run': {'workspace': {}, 'base': 'source', 'destination-profile': profile}}
        def git_result(root, command, *args, **kwargs):
            return json.dumps(source) if command == 'show' else 'topic'
        with patch.object(app, 'get', store.get), patch.object(app, 'git', git_result), \
                patch.object(app, 'ensure'), patch.object(app, 'save'), patch.object(app, 'preflight'), \
                patch.object(app, 'head', return_value='target'), patch.object(app, 'execute') as execute, \
                patch.object(app, 'workspace_snapshot', return_value={}), patch.object(app, 'imported_workspace'):
            app.dispatch('resume')
            execute.assert_called_once_with('source', [], None)
            self.assertEqual(app.QA, 'tests/acceptance/task005_live_test.go')
            self.assertEqual(app.asdict(app.PROFILE),profile)

    def test_workflows(self):
        self.assertTrue({'002', '003', '004', '005'} <= set(app.task_ids()))
        self.assertFalse(app.load_profile('002').allows('internal/storage/x.go'))
        legacy = app.load_profile('003')
        self.assertTrue(legacy.allows('internal/storage/x.go'))
        self.assertTrue(legacy.allows('Dockerfile'))
        self.assertIn('TestLocalReplay003', app.specification('003'))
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
        self.assertIn('F005', app.specification('005'))
        self.assertNotIn('TestLocalReplay003', app.PROFILE.prompt('005'))

    def test_new_offline_task_and_invalid_profiles(self):
        template = app.specification('005').replace('005','099')
        with patch.object(app, 'PROFILE_DIR', self.root):
            path = self.root / 'TASK-099.md'
            path.write_text(template)
            self.assertIn('099', app.task_ids())
            self.assertIn('TASK-099', app.load_profile('099').prompt('099'))
            for old, new in [('offline |','live |'), ('cmd/collector','internal/../tests'),
                             ('Runtime | Go','Runtime | Bash'), ('Đầu vào | tests','Đầu vào | /etc'),
                             ('Chế độ | offline |','Chế độ | offline |\n| Lệnh | echo hi |'),
                             ('Runtime | Go |','Runtime | Go |\n| Runtime | Go |'),
                             ('Runtime | Go |','Runtime | Go |\n| File bổ sung | .env |')]:
                path.write_text(template.replace(old,new))
                with self.subTest(new=new), self.assertRaises(RuntimeError):
                    app.load_profile('099')

    def test_roles_read_task_markdown(self):
        with patch.object(app,'save'), patch.object(app.sp,'Popen') as spawn:
            proc = spawn.return_value
            proc.communicate.return_value = (b'OK',None)
            proc.returncode = 0
            for tool,role in [('claude','CLAUDE.md'),('agy','GEMINI.md'),('codex','docs/workflow/review.md')]:
                app.agent('test',tool,self.root,'Review.')
                args = spawn.call_args.args[0]
                prompt = proc.communicate.call_args.args[0].decode() if tool=='codex' else args[2]
                self.assertIn('tasks/TASK-005.md',prompt)
                self.assertIn(role,prompt)
                self.assertIn('AGENTS.md',prompt)
                self.assertNotIn('PUBG_API_KEY',spawn.call_args.kwargs['env'])

    def test_conventional_main_history(self):
        history = ('a Merge pull request #8 from org/feat/TASK-006-silver\n'
                   'b feat(TASK-007): batch\nc feat(task-008): replay (#9)\n'
                   'd Revert "feat(TASK-009): rejected"\ne docs: feat/TASK-010-test')
        with patch.object(app,'git',return_value=history) as git:
            self.assertEqual(app.merged_tasks(),{'006':'a','007':'b','008':'c'})
            self.assertNotIn('--merges',git.call_args.args)

    def test_backlog_profiles(self):
        paths = {'009':'internal/simulator/publisher.go','010':'db/views.sql',
                 '011':'apps/dashboard/history.py','012':'apps/dashboard/session.py',
                 '013':'pipelines/episodes/rule.py','014':'reports/parity.md',
                 '015':'locks/release.lock','016':'benchmarks/validate.py'}
        self.assertTrue(set(paths) <= set(app.task_ids()))
        for task,path in paths.items():
            profile = app.load_profile(task)
            self.assertTrue(profile.allows(path))
            self.assertTrue(profile.allows(profile.suites[0]+'/test_unit.py'))
            for invalid in ('../'+path, 'tools/wwdm.py','compose.yaml','tests/acceptance/test.py',
                            profile.suites[0]+'/../outside.py',profile.suites[0]+'2/unit.py'):
                self.assertFalse(profile.allows(invalid), invalid)
        self.assertTrue(app.load_profile('009').allows('infra/compose/broker.yaml'))
        self.assertFalse(app.load_profile('009').allows('pipelines/spark/logic.py'))

    def steam_snapshot(self):
        root = self.root/'bronze'
        app.ROOT = self.root/'repo'
        app.TASK = '016'
        app.PROFILE = app.load_profile('016')
        app.QA = 'tests/acceptance/test_task016.py'
        app.config = app.Settings(bronze=str(root),limit=1)
        for kind in ('matches','telemetry','manifests'):
            (root/kind/'steam').mkdir(parents=True)
        for mid in ('a','b'):
            meta = dict(schema_version=1,shard='steam',match_id=mid,status='complete',
                        telemetry_verification='asset_link',fetched_at='2026-01-01T00:00:00Z')
            for folder,key,value in [('matches','match',{'data':{'id':mid}}),
                                     ('telemetry','telemetry',[{'_T':'test'}])]:
                raw = json.dumps(value).encode()
                (root/folder/'steam'/f'{mid}.json').write_bytes(raw)
                meta[key+'_sha256'] = hashlib.sha256(raw).hexdigest()
                meta[key+'_bytes'] = len(raw)
            (root/'manifests/steam'/f'{mid}.json').write_text(json.dumps(meta))
        return root

    def test_016_snapshot_integrity(self):
        root = self.steam_snapshot()
        selected = app.snapshot016()
        self.assertEqual(selected['matches'],1)
        app.config = app.Settings(bronze=str(root))
        self.assertEqual(app.snapshot016()['matches'],2)
        with patch.object(app,'get',return_value=selected), patch.object(app,'container_python') as run:
            with self.assertRaisesRegex(RuntimeError,'checkpoint'):
                app.offline(self.root,app.qa_command())
            run.assert_not_called()
        data = root/'telemetry/steam/a.json'
        data.write_bytes(b'[]')
        with self.assertRaisesRegex(RuntimeError,'checksum'):
            app.snapshot016()
        data.unlink()
        data.symlink_to('b.json')
        with self.assertRaisesRegex(RuntimeError,'symlink'):
            app.snapshot016()

    def test_016_qa_evidence_and_isolation(self):
        self.steam_snapshot()
        for folder in ('pipelines','tests/acceptance'):
            (self.root/folder).mkdir(parents=True)
        evidence = 'EVIDENCE REAL016 bronze=1 silver=1 gold=1 serving=1 dashboard=1 events=1 rejected=0 gold_rows=5 kills=2 mismatches=0'
        with patch.object(app,'get',return_value=app.snapshot016()), patch.object(app.sp,'run') as run:
            result = run.return_value
            result.returncode = 0
            result.stdout = b'OK'
            app.offline(self.root,app.python_test('benchmarks'))
            self.assertNotIn('WWDM_REAL_ROOT=/snapshot',run.call_args.args[0])
            for line in (evidence,'',evidence.replace('events=1','events=2'),evidence+'\n'+evidence):
                result.stdout = f'private\nRan 1 test in 1.00s\nOK\n{line}\n'.encode()
                rc,msg = app.offline(self.root,app.qa_command())
                self.assertEqual(rc==0,line==evidence)
                self.assertNotIn('private',msg)
                argv = run.call_args.args[0]
                self.assertIn('WWDM_REAL_ROOT=/snapshot',argv)
                self.assertTrue(any(x.endswith(':/snapshot:ro') for x in argv))
            run.side_effect = app.sp.TimeoutExpired('qa',1,output=b'private')
            rc,msg = app.offline(self.root,app.qa_command())
            self.assertEqual(rc,1)
            self.assertNotIn('private',msg)

    def test_overview_scope(self):
        profile = app.load_profile('011')
        self.assertEqual(profile.suites, ['apps/dashboard','services/serving'])
        for path in ('services/serving/writer.py','db/serving.sql'):
            self.assertTrue(profile.allows(path))
            self.assertFalse(app.load_profile('012').allows(path))
        for path in ('db/other.sql','db/serving.sql/test.py','services/serving2/test.py'):
            self.assertFalse(profile.allows(path))

    def test_overview_qa_artifacts(self):
        for folder in ('pipelines','tests/acceptance'):
            (self.root/folder).mkdir(parents=True)
        def simulate(argv, **kwargs):
            self.assertIn('WWDM_QA_ARTIFACT_DIR=/qa-artifacts',argv)
            mount = next(x for x in argv if x.endswith(':/qa-artifacts:rw'))
            path = Path(mount.split(':')[0])/'task011_fixture_figures'
            path.mkdir()
            svg = b'<svg/>'
            digest = hashlib.sha256(svg).hexdigest()[:16]
            (path/'manifest.json').write_text(json.dumps({'hits':{'svg_sha256':digest}}))
            if mode!='missing':
                (path/'hits.svg').write_bytes(svg if mode=='valid' else b'changed')
            return app.sp.CompletedProcess(argv,0,b'OK')
        with patch.multiple(app,TASK='011',PROFILE=app.load_profile('011'),
                            QA='tests/acceptance/test_task011.py'):
            with patch.object(app.sp,'run',side_effect=simulate):
                for mode in ('valid','missing','changed'):
                    rc,out = app.container_python(self.root,app.qa_command()[1:])
                    self.assertEqual(rc,0 if mode=='valid' else 1,out)
            self.assertEqual(len(list(self.root.glob('qa-figures-*'))),3)
            with patch.object(app.sp,'run') as run:
                run.return_value.stdout = b'OK'
                app.container_python(self.root,app.python_test('apps/dashboard')[1:])
                self.assertFalse(any('/qa-artifacts' in x for x in run.call_args.args[0]))

    def test_detector_optional_roots(self):
        with patch.object(app,'ROOT',self.root):
            self.assertFalse(app.load_profile('013').allows('apps/dashboard/chart.py'))
            (self.root/'apps/dashboard').mkdir(parents=True)
            detector = app.load_profile('013')
            self.assertTrue(detector.allows('apps/dashboard/chart.py'))
            self.assertFalse(detector.allows('services/serving/timeline.py'))

    def test_workflow_service_and_mounts(self):
        for folder in ('pipelines','tests/acceptance','internal','cmd','db'):
            (self.root/folder).mkdir(parents=True)
        with patch.multiple(app,TASK='009',PROFILE=app.load_profile('009')), patch.object(app.sp,'run') as run:
            run.return_value.stdout = b'OK'
            app.container_python(self.root,['-B','-c','pass'])
            argv = run.call_args.args[0]
            self.assertIn('streaming',argv)
            self.assertIn('/opt/offline.py',argv)
            self.assertIn(f'{self.root}/internal:/work/internal:ro',argv)
            self.assertFalse(any('/work/db' in x for x in argv))
            (self.root/'internal').rename(self.root/'original')
            (self.root/'internal').symlink_to(self.root/'original')
            with self.assertRaises(RuntimeError):
                app.workflow_mounts(self.root)

    def test_streaming_requires_go_and_independent_python(self):
        with patch.multiple(app,TASK='009',PROFILE=app.load_profile('009'),
                            QA='tests/acceptance/test_task009.py'):
            with patch.object(app,'offline',return_value=(1,'go failed')) as run:
                self.assertFalse(app.testing(self.root,'trial')[0])
                run.assert_called_once()
            result = (0,'test_one ... ok\nEVIDENCE lag=0\nRan 1 test in 1s\nOK\n')
            with patch.object(app,'offline',side_effect=[(0,''),(0,''),result,result,result]) as run:
                ok,proof = app.testing(self.root,'trial')
                self.assertTrue(ok)
                self.assertIn('test_task009.py',run.call_args.args[1])
                self.assertIn('EVIDENCE lag=0',proof)
                self.assertIn('-race',run.call_args_list[0].args[1])
            with patch.object(app,'offline',side_effect=[(0,''),(0,''),result,result,(0,'Ran 0 tests in 0s\nOK')]):
                self.assertFalse(app.testing(self.root,'trial')[0])

    def test_sync_owner_accept_without_merge_or_checkpoint(self):
        board = self.root/'README.md'
        board.write_text('**Có thể giao** — TASK-008.\n'
                         '| [001 · a](TASK-001.md) | P0 | Lead | Giao baseline | ACCEPTED |\n'
                         '| [008 · b](TASK-008.md) | P0 | Lead | 001 | READY |\n'
                         '| [009 · c](TASK-009.md) | P0 | Lead | 008 | PLANNED |\n')
        for task,status in [('008','READY'),('009','PLANNED')]:
            (self.root/f'TASK-{task}.md').write_text(f'P0 · DE · {status} · spec\n')
        with patch.object(app,'PROFILE_DIR',self.root), patch.object(app,'merged_tasks',return_value={}), \
                patch.object(app,'checkpoint_phase',return_value='-'):
            for invalid in ('001','999'):
                with self.assertRaises(RuntimeError):
                    app.show_board(True,True,[invalid])
            app.show_board(True,True,['008'])
            self.assertIn('ACCEPTED',(self.root/'TASK-008.md').read_text())
            saved=board.read_text()
            self.assertIn('**Có thể giao** — TASK-009.',saved)
            app.show_board(True,True)
            self.assertEqual(saved,board.read_text())

    def test_merge_history(self):
        with patch.object(app, 'git', return_value='abc feat/task-004\ndef feat/TASK-006-silver\nxyz docs/TASK-007'):
            self.assertEqual(app.merged_tasks(),{'004':'abc','006':'def'})

    def test_compose_python_isolated_from_agent_checkout(self):
        source = self.root/'clone'
        for folder in ('pipelines','tests/acceptance'):
            (source/folder).mkdir(parents=True)
        for task,service in [('006','normalize'),('007','spark')]:
            with patch.object(app,'PROFILE',app.load_profile(task)), patch.object(app.sp,'run') as run:
                run.return_value.stdout = b'OK'
                run.return_value.returncode = 0
                self.assertEqual(app.offline(source,app.python_test('pipelines/normalize')),(0,'OK'))
                args = run.call_args.args[0]
                env = run.call_args.kwargs['env']
                self.assertEqual(args[:6],['docker','compose','--env-file','/dev/null','-f',str(self.root/'compose.yaml')])
                self.assertEqual(args[args.index(service)+1],'python')
                self.assertIn('--rm',args)
                self.assertEqual(env['WWDM_SOURCE'],str(source))
                self.assertNotIn('PUBG_API_KEY',env)
        (source/'pipelines').rename(source/'real')
        (source/'pipelines').symlink_to(source/'real')
        with self.assertRaises(RuntimeError):
            app.compose_command(source)

    def test_runtime_scopes(self):
        self.assertFalse(app.load_profile('006').spark)
        spark = app.load_profile('007')
        self.assertTrue(spark.spark)
        self.assertTrue(spark.allows('pipelines/spark/job.py'))
        for path in ('pipelines/normalize/job.py','pipelines/spark/../job.py','tools/wwdm.py'):
            self.assertFalse(spark.allows(path))
        self.assertTrue(app.load_profile('008').allows('cmd/simulator/main.go'))

    def test_sync_preserves_owner_decision(self):
        board = self.root/'README.md'
        board.write_text('| [001 · a](TASK-001.md) | P0 | Lead | Giao baseline | ACCEPTED |\n'
                         '| [006 · b](TASK-006.md) | P0 | Lead | 001 | READY |\n'
                         '| [007 · c](TASK-007.md) | P0 | Lead | 006 | PLANNED |\n')
        for n,status in [('006','READY'),('007','PLANNED')]:
            (self.root/f'TASK-{n}.md').write_text(f'P0 · DE · {status} · spec\n')
        with patch.object(app,'PROFILE_DIR',self.root), patch.object(app,'merged_tasks',return_value={'006':'abc'}), \
                patch.object(app,'checkpoint_phase',return_value='APPROVED'):
            original = board.read_bytes()
            app.show_board(True,True)
            app.show_board(True,False,['006'])
            self.assertEqual(original,board.read_bytes())
            app.show_board(True,True,['006'])
            rows = app.board_rows(board.read_text())
            self.assertEqual(rows['006'][2],'ACCEPTED')
            self.assertEqual(rows['007'][2],'READY')
            self.assertIn('READY',(self.root/'TASK-007.md').read_text())

            board.write_bytes(original)
            app.show_board(True,True,['007'])
            rows = app.board_rows(board.read_text())
            self.assertEqual(rows['006'][2],'READY')
            self.assertEqual(rows['007'][2],'ACCEPTED')

    def test_spec_changed_blocks_resume(self):
        state={'base':'abc','task-spec':app.specification('005'),'task-sha256':'changed'}
        with patch.object(app,'get',state.get), patch.object(app,'execute') as run:
            for op in ('resume','apply','run'):
                with self.assertRaisesRegex(RuntimeError,'Đặc tả'):
                    app.dispatch(op)
            run.assert_not_called()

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


    def test_tournament_live_cli_guard(self):
        for args in (['005','live'], ['004','live','--tournament-id','t1'],
                     ['005','resume','--tournament-id','t1']):
            with patch.object(app.sys, 'argv', ['wwdm.py', *args]), \
                    patch.object(app.sys, 'stderr', StringIO()), self.assertRaises(SystemExit) as exc:
                app.main()
            self.assertEqual(exc.exception.code, 2)
        with patch.dict(app.os.environ, {'PUBG_API_KEY':''}):
            with self.assertRaisesRegex(RuntimeError, 'PUBG_API_KEY'):
                app.tournament_live('t1')
            with self.assertRaisesRegex(RuntimeError, 'Mã giải'):
                app.tournament_live('../t1')

    def test_tournament_evidence(self):
        def put(name, value):
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(value))
            return path

        def sidecar(name, data):
            path = put(name, {'data':data})
            put(path.with_suffix('.manifest.json'), dict(evidence='live',
                bytes=path.stat().st_size, sha256=app.digest(path)))

        steps = [dict(step=s, evidence='live', requests=1, succeeded=1, http_status={'200':1})
                 for s in ('listing','detail','match','telemetry')]
        put('runs/live/capability.json', dict(steps=steps,live_verification='SAMPLE_COMPLETE'))
        record = dict(shard='tournament',match_id='m1',source='tournament_live')
        put('runs/live/ids.jsonl',record)
        sidecar('bronze/tournaments/listings/live.json',[dict(id='t1')])
        sidecar('bronze/tournaments/details/t1/live.json',
                dict(id='t1',relationships=dict(matches=dict(data=[dict(id='m1'),dict(id='m2')]))))
        manifest=dict(shard='tournament',match_id='m1',status='complete')
        for kind, folder, value in [('match','matches',dict(data=dict(id='m1',attributes={}))),
                                    ('telemetry','telemetry',[{'_T':'LogMatchStart','_D':'2026-01-01T00:00:00Z'}])]:
            path=put(f'bronze/{folder}/tournament/m1.json',value)
            manifest[kind+'_bytes']=path.stat().st_size
            manifest[kind+'_sha256']=app.digest(path)
        path=put('bronze/manifests/tournament/m1.json',manifest)
        put('snapshots/live/sources.jsonl',dict(**record,tournament_id='t1',manifest_sha256=app.digest(path)))
        self.assertEqual(app.tournament_status(self.root)['match'], {'200':1})
        result=app.tournament_evidence(self.root,'t1')
        self.assertEqual((result['pairs'],result['linked_matches'],result['events']),(1,2,1))
        put('bronze/telemetry/tournament/m1.json',[])
        with self.assertRaisesRegex(RuntimeError,'Checksum'):
            app.tournament_evidence(self.root,'t1')
        steps[-1]['evidence']='mock'
        put('runs/live/capability.json',dict(steps=steps,live_verification='SAMPLE_COMPLETE'))
        with self.assertRaisesRegex(RuntimeError,'bằng chứng live'):
            app.tournament_evidence(self.root,'t1')


if __name__ == '__main__':
    unittest.main()
