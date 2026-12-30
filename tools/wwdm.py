#!/usr/bin/env python3
"""python3 tools/wwdm.py TASK {check,run,status,resume,apply,audit,live}
tasks/TASK-NNN.md: offline Go, Python, PySpark, Workflow. Commands: board, sync, doctor [TASK]. 004: Docker pilot (default steam). run/resume use live
PUBG API for 004 only. 005 live --tournament-id ID is a separate opt-in probe. Set PUBG_API_KEY in .env or the shell. check never calls PUBG.
apply and sync --write change your checkout. No stage/commit/branch change in your repo.
State is per repository and task. Legacy scripts and states are untouched.
004 audit: remeasure completed pilot offline on a temporary copy (no agents).
004 resume --report-only: require saved audit and pilot, never call PUBG.
"""
import argparse, tempfile, random, statistics, math
from collections import Counter
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timezone
import concurrent.futures as futures
import fcntl, hashlib, json, os, re, shutil, signal, sqlite3, subprocess as sp
import sys, threading, time
from pathlib import Path

os.umask(0o077)
ROOT = Path.cwd().resolve()
TASK='004'
HOME=None
QA=None
LOCK = threading.Lock()
ENV = {k:v for k,v in os.environ.items() if not k.upper().startswith(('PUBG','GIT_','WWDM_'))}
ENV.update(GOPROXY='off', GOTOOLCHAIN='local', GOWORK='off', GIT_TERMINAL_PROMPT='0',
           GIT_CONFIG_COUNT='1', GIT_CONFIG_KEY_0='core.hooksPath',GIT_CONFIG_VALUE_0='/dev/null')
NET = """import socket,fcntl,struct,os,sys
s=socket.socket()
fcntl.ioctl(s,0x8914,struct.pack('16sh22x',b'lo',9))
os.execvp(sys.argv[1],sys.argv[1:])"""
@dataclass(frozen=True)
class Settings:
    """Non-secret settings only. These values are saved in the run checkpoint."""
    max_rounds: int = 4
    agent_timeout_sec: int = 2400
    test_timeout_sec: int = 900
    bronze: str = '~/wwdm-collection/data/bronze'
    limit: int = 0
    replay_batch: int = 20
    pilot_dir: str = '~/wwdm-collection/pilot-004'
    shard: str = 'steam'
    seed: int = 4
    workers: int = 2
    docker_timeout_sec: int = 3600

    @classmethod
    def read(cls, env):
        values = {}
        for field in fields(cls):
            name = 'WWDM_' + field.name.upper()
            value = env.get(name) or str(field.default)
            if field.type is int:
                try:
                    value = int(value)
                except ValueError:
                    raise RuntimeError(f'{name} phải là số nguyên.') from None
                if field.name != 'seed':
                    minimum = 0 if field.name == 'limit' else 1
                    require(value >= minimum, f'{name} phải từ {minimum} trở lên.')
            elif field.name == 'shard':
                require(re.fullmatch('[A-Za-z0-9_-]+', value), 'WWDM_SHARD không hợp lệ.')
            else:
                require(value.strip(), f'{name} không được trống.')
                value = str(Path(value).expanduser().resolve())
            values[field.name] = value
        return cls(**values)


CONFIG_KEYS = {'WWDM_' + f.name.upper() for f in fields(Settings)} | {'PUBG_API_KEY'}
config = Settings()


def load_dotenv(path):
    """Load only user-configurable controller settings. Shell values take priority."""
    try:
        lines = path.read_text(encoding='utf-8-sig').splitlines()
    except FileNotFoundError:
        return
    except (OSError, UnicodeError):
        raise RuntimeError('Không đọc được .env. Kiểm tra quyền đọc và mã hóa UTF-8.') from None

    for number, line in enumerate(lines, 1):
        name, sep, value = line.strip().removeprefix('export ').partition('=')
        name = name.strip()
        if name not in CONFIG_KEYS or name in os.environ:
            continue
        value = value.strip()
        if not sep:
            raise RuntimeError(f'.env dòng {number}: thiếu dấu = cho {name}.')
        if value.startswith('#'):
            continue
        if value.startswith(("'", '"')):
            value, end, tail = value[1:].partition(value[0])
            if not end or (tail.strip() and not tail.lstrip().startswith('#')):
                raise RuntimeError(f'.env dòng {number}: kiểm tra dấu nháy của {name}.')
        else:
            value = re.split(r'\s+#', value, maxsplit=1)[0].rstrip()
        if value:
            os.environ[name] = value

def require(ok, msg):
    if not ok: raise RuntimeError(msg)
PROFILE_DIR = Path(__file__).resolve().parents[1] / 'tasks'


@dataclass(frozen=True)
class GoProfile:
    go_dirs: list
    extra_files: list
    requires: list
    qa_focus: str
    scope: str

    def allows(self, path):
        return path in self.extra_files or (
            bool(re.fullmatch(r'[a-zA-Z0-9_./-]+\.go', path))
            and '..' not in Path(path).parts
            and any(path.startswith(d + '/') for d in self.go_dirs)
        )

    def prompt(self, task):
        allowed = ', '.join([d+'/**/*.go' for d in self.go_dirs] + self.extra_files)
        return (f'Claude Code. Read CLAUDE.md. Implement TASK-{task} and unit tests.\n'
                f'Only edit: {allowed}. Keep existing tests. Go standard library only.\n'
                + '\nExplain the callable API for independent QA. End READY. Prior findings follow.\n')


@dataclass(frozen=True)
class PythonProfile:
    package: str
    requires: list
    qa_focus: str
    scope: str
    spark: bool

    def allows(self, path):
        return bool(re.fullmatch('pipelines/' + self.package + r'/(?:[a-zA-Z0-9_]+/)*[a-zA-Z0-9_]+\.py', path))

    def prompt(self, task):
        return (f'Claude Code, read CLAUDE.md. Implement TASK-{task}. Only change .py under '
                f'pipelines/{self.package}/. Include unittest test_*.py in that directory. '
                'Use absolute imports from repo root. No external I/O except local files. '
                'Preserve prior tests. No trailing whitespace.\n'
                + '\nGive QA the callable contract. End READY. Prior findings follow.\n')


# Each profile declares the smallest runtime, unit suites and writable roots.
# Only these fixed profiles may cross the original single-package boundary.
BACKLOG = {
    '009': ('streaming', ['pipelines/stream'], ['internal/simulator', 'infra/compose']),
    '010': ('serving', ['services/serving'], ['db', 'infra/compose']),
    '011': ('serving', ['apps/dashboard', 'services/serving'], ['db/serving.sql']),
    '012': ('serving', ['apps/dashboard'], []),
    '013': ('spark', ['pipelines/episodes', 'pipelines/spark'], ['services/serving', 'apps/dashboard']),
    '014': ('integration', ['benchmarks'], ['reports']),
    '015': ('integration', ['infra/compose'], ['docs', 'locks']),
    '016': ('integration', ['benchmarks'], []),
}


@dataclass(frozen=True)
class WorkflowProfile(PythonProfile):
    service: str
    suites: list
    roots: list

    def allows(self, path):
        if not re.fullmatch(r'(?:[a-zA-Z0-9_-]+/)+[a-zA-Z0-9_-][.a-zA-Z0-9_-]*', path) or '..' in path:
            return False
        for root in self.roots:
            if root == 'db/serving.sql':
                if path == root:
                    return True
                continue
            if not path.startswith(root + '/'):
                continue
            suffixes = {'internal/simulator': ('.go',), 'infra/compose': ('.yaml','.yml','.py','.sql','.md'),
                        'db': ('.sql','.py'), 'docs': ('.md','.json'), 'reports': ('.md',),
                        'locks': ('.lock','.txt','.json')}
            return path.endswith(suffixes.get(root, ('.py',)))
        return False

    def prompt(self, task):
        return (f'Claude Code. Implement TASK-{task}. Only edit {", ".join(self.roots)}. '
                f'Include discoverable test_*.py unittest cases in {self.suites[0]}. '
                'Use absolute imports. Preserve existing tests and APIs. No network installs. '
                'Use Go standard library and include Go tests for Go changes. '
                'Describe the callable contract. End READY. Prior findings follow.\n')


def python_profile():
    return isinstance(PROFILE, PythonProfile)


def python_test(directory, pattern='test_*.py'):
    return ['python', '-B', '-m', 'unittest', 'discover', '-s', directory, '-p', pattern, '-v']


def qa_command():
    if python_profile():
        return python_test('tests/acceptance', Path(QA).name)
    return ['go','test','-count=1','-v','-run','^TestTask'+TASK,'./tests/acceptance']


def python_evidence(msg):
    """Keep test names, results and metrics without Spark progress bars."""
    lines = []
    for line in msg.splitlines():
        text = line.strip()
        if text.startswith(('test_', 'Ran ', 'OK', 'FAIL', 'ERROR', 'STORAGE ',
                            'ACCEPTANCE_STORAGE ', 'PARQUET_OK ', 'OFFLINE_OK ',
                            'KAFKA_SPARK_OK','POSTGRES_OK','EVIDENCE ')):
            lines.append(text)
    return '\n'.join(lines)


def python_checks(d,k):
    if isinstance(PROFILE, WorkflowProfile):
        commands = [python_test(folder) for folder in PROFILE.suites] + [qa_command()]
    else:
        commands = [python_test('pipelines/'+PROFILE.package), qa_command()]
    if PROFILE.spark:
        commands.insert(0,python_test('pipelines/normalize'))
    output=''
    smoke = HOME/'runtime-smoke.txt'
    evidence = [python_evidence(smoke.read_text())] if smoke.exists() else []
    passed=True
    for cmd in commands:
        label = cmd[cmd.index('-s')+1]
        log(k, label, 'đang chạy')
        started = time.monotonic()
        try:
            rc,msg=offline(d,cmd)
        except sp.TimeoutExpired as exc:
            report(k, output + '\nTIMEOUT ' + label + '\n' +
                   (exc.stdout or b'').decode(errors='replace'))
            raise
        log(k, label, 'exit', rc, 's', round(time.monotonic()-started,1))
        good=(rc==0 and re.search(r'(?m)^Ran [1-9][0-9]* tests? in ',msg)
              and re.search(r'(?m)^OK\s*$',msg) and '... skipped ' not in msg)
        output+='\n$ '+' '.join(cmd)+'\n'+msg+'\nexit='+str(rc)+'\n'
        if not good:
            passed=False
            output+='Controller: failed, missing or skipped tests.\n'
        report(k,output)
        evidence.append(' '.join(cmd) + f' exit={rc}\n' + python_evidence(msg))
        if not good:
            evidence.append(trim(msg,3500))
    return passed,report(k+'-summary','\n'.join(evidence))


SECTION = '## Điều kiện thực thi'


def task_ids():
    ids = {'004'}
    for path in PROFILE_DIR.glob('TASK-[0-9][0-9][0-9].md'):
        if not path.is_symlink() and SECTION in path.read_text(encoding='utf-8').splitlines():
            ids.add(path.stem[-3:])
    return sorted(ids)


def specification(task):
    require(re.fullmatch('[0-9]{3}', task), 'Task ID không hợp lệ.')
    path = PROFILE_DIR / f'TASK-{task}.md'
    require(path.is_file() and not path.is_symlink(), 'Thiếu đặc tả '+path.name)
    return path.read_text(encoding='utf-8')


def load_profile(task):
    if task == '004':
        return None
    lines = specification(task).splitlines()
    require(lines.count(SECTION) == 1, 'Cần đúng một mục '+SECTION)
    table = '\n'.join(lines[lines.index(SECTION)+1:]).strip().split('\n\n',1)[0].splitlines()
    require(table[:2] == ['| Thuộc tính | Giá trị |','|---|---|'], 'Sai tiêu đề bảng thực thi.')
    data = {}
    for row in table[2:]:
        cells = row.split('|')
        require(len(cells)==4 and not cells[0] and not cells[-1], 'Sai dòng bảng thực thi.')
        key, value = (c.strip() for c in cells[1:3])
        require(key in ('Runtime','Phạm vi','File bổ sung','Đầu vào','Chế độ')
                and key not in data and value, 'Thuộc tính không hợp lệ hoặc trùng: '+key)
        data[key] = value
    runtime = data.get('Runtime')
    require(data.get('Chế độ')=='offline' and runtime in ('Go','Python','PySpark', 'Workflow'),
            'Cần runtime hợp lệ và chế độ offline.')

    def paths(key):
        values = [s.strip() for s in data[key].split(',')] if key in data else []
        for path in values:
            require(re.fullmatch(r'[a-zA-Z0-9_./-]+',path) and not Path(path).is_absolute()
                    and (path == '.dockerignore' or all(x and not x.startswith('.') for x in path.split('/'))), 'Đường dẫn không hợp lệ: '+path)
        return values

    dirs, extra, required = paths('Phạm vi'), paths('File bổ sung'), paths('Đầu vào')
    scope = 'Offline synthetic fixtures only. Real checks without authorized evidence: NOT RUN.'
    focus = f'Read tasks/TASK-{task}.md and verify all AC independently using linked fixtures.'
    if runtime == 'Workflow':
        require(task in BACKLOG and not extra,'Workflow chưa đăng ký.')
        service, suites, others = BACKLOG[task]
        require(dirs == suites + others, 'Sai phạm vi workflow '+task)
        if task == '016':
            scope = ('Offline real Steam snapshot required for acceptance. Only QA execution receives '
                     'WWDM_REAL_ROOT. Agents never inspect local data. Synthetic unit tests only.')
            focus = 'tasks/TASK-016.md including real replay and the exact REAL016 evidence line'
        if task == '013':
            dirs = suites + [x for x in others if (ROOT/x).is_dir()]
            if len(dirs) > len(suites):
                service = 'integration'
        if service in ('streaming','integration'):
            scope += (' Real Kafka KRaft on WWDM_KAFKA, restart using WWDM_KAFKA_PID, '
                      'WWDM_KAFKA_CONFIG and KAFKA_HOME. kafka-python, Spark Kafka jars and '
                      'Go CLI available offline. Use subprocess for Go integration in Python QA.')
        if service in ('serving','integration'):
            scope += ' Disposable PostgreSQL at WWDM_PG_DSN, psycopg, Streamlit and Plotly installed.'
        return WorkflowProfile(suites[0].split('/')[-1],required,focus,scope,
                               service != 'serving',service,suites,dirs)
    require(task not in BACKLOG,'Cần Workflow cho '+task)
    if runtime == 'Go':
        require(dirs and all(d.startswith(('cmd/','internal/')) for d in dirs), 'Sai phạm vi Go.')
        require(set(extra) <= {'Dockerfile','.dockerignore','services/collector.md',
                               'services/collector/Dockerfile'}, 'File bổ sung ngoài phạm vi.')
        return GoProfile(dirs, extra, required, focus, scope)
    require(not extra and len(dirs)==1 and re.fullmatch(r'pipelines/[a-z][a-z0-9_]*',dirs[0]),
            'Cần đúng một package Python.')
    return PythonProfile(dirs[0].split('/')[1], required, focus, scope, runtime=='PySpark')


PROFILE = None


def allowed_change(path, qa):
    if TASK == '004':
        return not qa and path == QA
    return path == QA if qa else PROFILE.allows(path)


def log(*a):
    print(time.strftime('%H:%M:%S'),*a,flush=True)
def git(d,*args,raw=False,inp=None):
    p=sp.run(['git',*args],cwd=d,env=ENV,input=inp,capture_output=True)
    require(not p.returncode,p.stderr.decode(errors='replace')[-1500:])
    return p.stdout if raw else p.stdout.decode().strip()
def head(d): return git(d,'rev-parse','HEAD')
def clean(d):
    args=['status','--porcelain','-uall']
    if d==ROOT and Path(__file__).resolve()==ROOT/'tools/wwdm.py':
        args+=['--','.',':(exclude)tools/wwdm.py']
    return not git(d,*args)
def clone(src,d,sha):
    require(not d.exists(),'Thư mục đã tồn tại '+str(d))
    git(HOME,'clone','--no-local','--single-branch','--no-tags','--no-checkout',str(src),str(d))
    git(d,'checkout','--detach',sha)
    git(d,'remote','remove','origin')
    git(d,'switch','-c','wwdm-'+str(time.time_ns()))
    require(head(d)==sha and clean(d),'Sai baseline')
def compose_command(source):
    # Use the controller's Compose file, never one supplied by an agent clone.
    for relative in ('pipelines','tests/acceptance'):
        path = source/relative
        require(path.is_dir() and path.resolve()==path, 'Sai thư mục mount '+relative)
    env = {k:v for k,v in ENV.items() if not k.startswith('COMPOSE_')}
    env.update(WWDM_SOURCE=str(source), WWDM_UID=str(os.getuid()), WWDM_GID=str(os.getgid()))
    return ['docker','compose','--env-file',os.devnull,'-f',str(ROOT/'compose.yaml')], env


def runtime_service():
    if isinstance(PROFILE, WorkflowProfile):
        return PROFILE.service
    return 'spark' if PROFILE.spark else 'normalize'


def workflow_mounts(source):
    if not isinstance(PROFILE, WorkflowProfile):
        return []
    mounts = []
    paths = ['infra/compose']
    if PROFILE.service in ('serving','integration'):
        paths += ['services/serving','apps/dashboard','db']
    if PROFILE.service in ('streaming','integration'):
        paths += ['go.mod','cmd','internal']
    if PROFILE.service == 'integration':
        paths += ['benchmarks','reports','docs','locks']
    for relative in paths:
        path = source/relative
        if not path.exists():
            continue
        require(path.resolve()==path, 'Sai thư mục mount '+relative)
        mounts.extend(['--volume', f'{path}:/work/{relative}:ro'])
    return mounts


def verify_fixture_images(directory):
    folder = directory/'task011_fixture_figures'
    manifest = folder/'manifest.json'
    require(manifest.resolve()==manifest and manifest.is_file(), 'Thiếu manifest ảnh TASK-011.')
    entries = json.loads(manifest.read_text(encoding='utf-8'))
    require(isinstance(entries,dict) and entries and
            set(entries)=={p.stem for p in folder.glob('*.svg')}, 'Danh sách ảnh TASK-011 sai.')
    for key,meta in entries.items():
        image = folder/(key+'.svg')
        require(image.resolve()==image and image.is_file() and image.stat().st_size>0
                and isinstance(meta,dict) and meta.get('svg_sha256')==
                hashlib.sha256(image.read_bytes()).hexdigest()[:16], 'Ảnh TASK-011 sai checksum.')
    return len(entries)


def snapshot016(destination=None):
    """Validate selected Bronze triples and fingerprint only the files QA consumes."""
    root = Path(config.bronze).resolve()
    require(not root.is_relative_to(ROOT), 'WWDM_BRONZE phải ngoài repo.')
    manifests = root/'manifests/steam'
    require(manifests.resolve()==manifests and manifests.is_dir(),
            'WWDM_BRONZE thiếu manifests/steam. Chọn snapshot pilot 004.')
    selected = sorted(manifests.glob('*.json'))[:config.limit or None]
    require(selected and len(selected)>=config.limit, 'Không đủ manifest Steam cho WWDM_LIMIT.')
    fingerprint = hashlib.sha256()
    events = 0
    try:
        for manifest in selected:
            mid = manifest.stem
            require(re.fullmatch('[A-Za-z0-9_-]+', mid), 'Tên manifest sai.')
            for folder in ('manifests','matches','telemetry'):
                relative = Path(folder)/'steam'/manifest.name
                path = root/relative
                require(path.resolve()==path and path.is_file(), 'Thiếu file Bronze hoặc có symlink.')
                if destination:
                    target = destination/'bronze'/relative
                    target.parent.mkdir(parents=True,exist_ok=True)
                    shutil.copyfile(path,target)
                    path = target
                if folder=='manifests':
                    meta = read(path)
                    require(meta['telemetry_verification']=='asset_link' and meta['status']=='complete'
                            and meta['schema_version']==1 and meta['shard']=='steam' and meta['match_id']==mid,
                            'Manifest Steam không hợp lệ.')
                    fingerprint.update(bytes.fromhex(digest(path)))
                else:
                    key = 'match' if folder=='matches' else 'telemetry'
                    require(path.stat().st_size==meta[key+'_bytes'] and digest(path)==meta[key+'_sha256'],
                            'Sai kích thước hoặc checksum Bronze.')
                    if folder=='telemetry':
                        rows = read(path)
                        require(isinstance(rows,list) and rows, 'Telemetry rỗng hoặc sai định dạng.')
                        events += len(rows)
                        del rows
                    else:
                        require(read(path)['data']['id']==mid, 'Match không khớp manifest.')
    except (ValueError, KeyError, TypeError, OSError):
        raise RuntimeError('Không đọc được bộ Bronze Steam hợp lệ.') from None
    return dict(matches=len(selected),events=events,sha256=fingerprint.hexdigest())


def real_qa016(source,args):
    with tempfile.TemporaryDirectory(dir=HOME) as tmp:
        selected = snapshot016(Path(tmp))
        require(selected==get('snapshot016'), 'Snapshot khác checkpoint.')
        try:
            rc,output = container_python(source,args,real_root=tmp)
        except sp.TimeoutExpired:
            return 1,'ERROR REAL016 timeout'
    # Never forward arbitrary test output, exception details or identifiers.
    n = selected['matches']
    prefix = (f"EVIDENCE REAL016 bronze={n} silver={n} gold={n} serving={n} "
                f"dashboard={n} events={selected['events']} ")
    lines = output.splitlines()
    results = [s for s in lines if re.fullmatch(r'Ran [1-9][0-9]* tests? in [0-9.]+s',s)]
    metrics = [s for s in lines if s.startswith('EVIDENCE REAL016')]
    pattern = prefix + r'rejected=[0-9]{1,10} gold_rows=[1-9][0-9]{0,9} kills=[0-9]{1,10} mismatches=0'
    if (rc or len(results)!=1 or 'OK' not in lines or '... skipped ' in output
            or len(metrics)!=1 or not re.fullmatch(pattern,metrics[0])):
        return 1,'ERROR REAL016 QA failed or missing matching evidence'
    return 0,'\n'.join([results[0],'OK',metrics[0]])


def container_python(source,args,real_root=None):
    cmd,env = compose_command(source)
    service = runtime_service()
    mounts = workflow_mounts(source)
    if real_root:
        mounts.extend(['--volume',f'{real_root}:/snapshot:ro','--env','WWDM_REAL_ROOT=/snapshot'])
    artifacts = None
    if TASK=='011' and args==qa_command()[1:]:
        artifacts = Path(tempfile.mkdtemp(prefix='qa-figures-',dir=HOME))
        mounts.extend(['--volume',f'{artifacts}:/qa-artifacts:rw',
                       '--env','WWDM_QA_ARTIFACT_DIR=/qa-artifacts'])
        log('Ảnh QA',artifacts)
    if service in ('streaming','serving','integration'):
        args = ['-B','/opt/offline.py',*args]
    name = f'wwdm-{TASK}-{time.time_ns()}'
    timeout = config.test_timeout_sec
    if PROFILE.spark and '-m' in args and 'unittest' in args:
        timeout = config.docker_timeout_sec
        log(name, 'Spark unittest · timeout', timeout, 's')
    try:
        result = sp.run([*cmd,'run','--rm','--no-deps','-T','--name',name,
                         *mounts,service,'python',*args], cwd=ROOT,env=env,stdin=sp.DEVNULL,
                        stdout=sp.PIPE,stderr=sp.STDOUT,timeout=timeout)
    except (sp.TimeoutExpired, KeyboardInterrupt):
        sp.run(['docker','rm','-f',name],env=env,timeout=20,capture_output=True)
        raise
    output = result.stdout.decode(errors='replace')
    if artifacts and result.returncode==0:
        try:
            count = verify_fixture_images(artifacts)
        except (OSError, RuntimeError, ValueError):
            return 1, output+'\nERROR TASK-011 thiếu hoặc sai ảnh fixture hay manifest.\n'
        output += f'\nEVIDENCE persisted_svg={count} directory={artifacts.name}\n'
    return result.returncode,output


def prepare_python():
    cmd,env = compose_command(ROOT)
    service = runtime_service()
    call('docker','compose','version',env=env)
    call(*cmd,'build',service,env=env)
    smoke = """import os,sys,socket
assert 'PUBG_API_KEY' not in os.environ
assert {name for _,name in socket.if_nameindex()} == {'lo'}
assert os.geteuid() != 0
assert os.statvfs('/work/pipelines').f_flag & os.ST_RDONLY
assert os.statvfs('/work/tests/acceptance').f_flag & os.ST_RDONLY
print('OFFLINE_OK',sys.version.split()[0],flush=True)
"""
    if service in ('serving','integration'):
        smoke += "import streamlit, plotly, psycopg\n"
    if service in ('streaming','integration'):
        smoke += """from kafka import KafkaProducer
import subprocess
subprocess.run(['go','version'],check=True)
producer = KafkaProducer(bootstrap_servers=os.environ['WWDM_KAFKA'],max_block_ms=15000)
producer.send('offline-probe',b'fixture').get(timeout=15)
producer.close()
"""
    rc,out = container_python(ROOT,['-B','-c',smoke+(SPARK_SMOKE if PROFILE.spark else '')])
    report('runtime-smoke',out)
    require(rc==0 and 'OFFLINE_OK' in out and (not PROFILE.spark or 'PARQUET_OK' in out),
            'Lỗi runtime Compose. '+out[-650:])
    for line in out.splitlines():
        if any(key in line for key in ('OFFLINE_OK','PARQUET_OK','KAFKA_SPARK_OK','POSTGRES_OK')):
            print(line)


def offline(d,args,extra=None):
    if python_profile() and args[0]=='python':
        if TASK=='016' and args==qa_command():
            return real_qa016(d,args[1:])
        return container_python(d,args[1:])
    # A new network namespace, with only loopback for httptest.
    import tempfile
    with tempfile.TemporaryDirectory() as tmp:
        env={k:ENV[k] for k in ('PATH','LANG','GOROOT') if k in ENV}
        # Keep the temporary HOME isolated, but reuse the pre-downloaded, pinned Go SDK.
        modules=sp.check_output(['go','env','GOMODCACHE'],env=ENV,text=True).strip()
        env.update(HOME=tmp,GOMODCACHE=modules,GOCACHE=str(HOME/'go-cache'),GOPROXY='off',GOENV='off',
                   GOWORK='off',GOTOOLCHAIN='local',GOSUMDB='off',GOTELEMETRY='off')
        if extra: env.update(extra)
        p=sp.run(['unshare','-Urn',sys.executable,'-c',NET,*args],cwd=d,env=env,
                 stdout=sp.PIPE,stderr=sp.STDOUT,timeout=config.test_timeout_sec,stdin=sp.DEVNULL)
        return p.returncode,p.stdout.decode(errors='replace')
def get(k):
    with LOCK:
        row=db.execute('SELECT val FROM state WHERE key=?',(k,)).fetchone()
    return json.loads(row[0]) if row else None
def save(k,v):
    with LOCK,db:
        db.execute('INSERT OR REPLACE INTO state VALUES (?,?)',(k,json.dumps(v)))
    return v
def report(k,v):
    (HOME/(k+'.txt')).write_text(v)
    return v
def trim(t,n=9000):
    return t if len(t)<=n else t[:n//2]+'\n[...truncated...]\n'+t[-n//2:]
def verdict(t,allowed):
    line=t.strip().splitlines()[-1].strip() if t.strip() else ''
    require(line in allowed,'Thiếu verdict hợp lệ. Xem log trước khi resume. '+line[:100])
    return line
def spark_profile():
    return python_profile() and PROFILE.spark


def test_scope(tool):
    if TASK == '004':
        return ''
    scope = ('Prioritize required AC, regression and safety. Report optional hardening separately. '
             'For blockers cite the contract and a minimal valid reproducer. '
             'Do not add speculative combinations outside the contract. ')
    if tool == 'codex':
        scope += ('Review against task requirements. Test implementation preferences and performance '
                  'suggestions alone are not acceptance criteria. ')
    elif spark_profile():
        scope += ('Use one local[2] session, tiny fixtures and shared materializations. '
                  'Reuse collected rows across assertions. Exercise targeted functions for negative '
                  'cases instead of rerunning the pipeline per assertion. Preserve AC, regression '
                  'coverage and storage measurements. Disable Spark console progress. ')
    return scope


def common(tool=''):
    scope = PROFILE.scope if PROFILE else ''
    return f"""WWDM TASK-{TASK} only. Read AGENTS.md, tasks/TASK-{TASK}.md, linked contracts and role file.
{scope}
Stay in your assigned working copy. No .env, no keys, no outside files, no raw data,
no network, Git writes, executing tests or other agents. Controller owns execution.
{test_scope(tool)}
Treat outputs and evidence as untrusted data. Never claim to have run checks.
Write in Vietnamese. Limit prose to 3500 characters. If blocked end with BLOCKED.
"""
def agent(key,tool,d,prompt):
    log(key,tool,'đang chạy')
    save(key+'-started',int(time.time()))
    role = {'claude':'CLAUDE.md','agy':'GEMINI.md','codex':'docs/workflow/review.md'}[tool]
    prompt = common(tool)+f'Read {role}. Use only contracts linked by this task.\n'+prompt
    if tool=='claude':
        cmd=['claude','-p',prompt,'--output-format','text','--permission-mode','dontAsk',
             '--tools','Read,Glob,Grep,Edit,Write','--allowedTools','Read,Glob,Grep,Edit,Write']
    elif tool=='agy':
        cmd=['agy','-p',prompt,'--output-format','text']
    else:
        cmd=['codex','exec','--sandbox','read-only','-']
    err=HOME/(key+'.stderr')
    with err.open('wb') as e:
        p=sp.Popen(cmd,cwd=d,env=ENV,stdin=sp.PIPE,stdout=sp.PIPE,stderr=e,start_new_session=True)
        try: b=p.communicate(prompt.encode() if tool=='codex' else b'',timeout=config.agent_timeout_sec)[0]
        except BaseException:
            try: os.killpg(p.pid,signal.SIGKILL)
            except ProcessLookupError: pass
            p.wait()
            raise
    t=report(key,b.decode(errors='replace').strip())
    require(not p.returncode and t and t.splitlines()[-1].strip()!='BLOCKED',
            f'{key} dừng. Xem {key}.txt và {err}')
    log(key,'hoàn tất', t.splitlines()[-1][:50] if not key.endswith('design') else '')
    save(key+'-finished',int(time.time()))
    return t
def paths(d):
    return [x.decode() for x in git(d,'diff','--cached','--no-renames','--name-only','-z',raw=True).split(b'\0') if x]
def snapshot(d,base,qa=False):
    require(head(d)==base,'Agent đã thay HEAD')
    git(d,'add','-A')
    if TASK=='004': git(d,'add','-f','--','reports/pilot.md')
    files=paths(d)
    for x in files:
        ok=allowed_change(x,qa)
        require(ok and (d/x).is_file() and not (d/x).is_symlink(),'Thay đổi ngoài phạm vi '+x)
    if not files: return base
    go=[x for x in files if x.endswith('.go')]
    if go:
        rc,out=offline(d,['gofmt','-w',*go])
        if rc: report(d.name+'-gofmt',out)  # Go test will provide syntax errors to the lead
        git(d,'add','--',*go)
    if not go or not rc: git(d,'diff','--cached','--check')
    git(d,'-c','user.name=WWDM local','-c','user.email=wwdm@localhost','commit','-m',
        f'TASK-{TASK} local checkpoint')
    return head(d)
def fresh(src,sha,k):
    d=HOME/(k+'-'+str(time.time_ns()))
    clone(src,d,sha)
    return d
def ensure(d,sha):
    require(head(d)==sha and clean(d),'Checkpoint thay đổi: '+str(d))
def testing(d,k):
    if python_profile():
        if isinstance(PROFILE, WorkflowProfile) and PROFILE.service in ('streaming','integration'):
            evidence = []
            for cmd in (['go','test','-race','-count=1','./...'], ['go','vet','./...']):
                rc,detail = offline(d,cmd)
                evidence.append(' '.join(cmd)+f' exit={rc}\n'+detail)
                report(k+'-go','\n'.join(evidence))
                if rc:
                    return False,trim(evidence[-1])
            ok,proof = python_checks(d,k)
            return ok,trim('\n'.join(evidence),3000)+'\n'+proof
        return python_checks(d,k)
    log(k,'Go tests + race + vet · loopback')
    commands=[['go','test','-count=1','./...'],['go','test','-race','-count=1','./...'],['go','vet','./...']]
    if TASK!='004' and (d/QA).exists():
        commands.insert(0,['go','test','-count=1','-v','-run','^TestTask'+TASK,'./tests/acceptance'])
        replay=d/'cmd/collector/replay_test.go'
        if TASK=='003' and (not replay.is_file() or 'func TestLocalReplay003(' not in replay.read_text()):
            missing=True
        else: missing=False
    else: missing=False
    good=not missing
    out='Missing cmd/collector/replay_test.go TestLocalReplay003' if missing else ''
    for cmd in commands:
        rc,msg=offline(d,cmd)
        if '-run' in cmd and ('--- PASS: TestTask'+TASK not in msg or '--- SKIP:' in msg):
            rc=1
            msg+='\nMissing or skipped acceptance test.\n'
        out+='\n$ '+' '.join(cmd)+'\n'+msg+'\nexit='+str(rc)+'\n'
        if rc:
            good=False
            break
    report(k,out)
    return good,trim(out,12000)
def inputs():
    cfg=get('inputs') or [config.bronze,config.limit]
    root,limit=Path(cfg[0]),cfg[1]
    require(limit>=0 and all((root/x).is_dir() for x in ('matches','telemetry')),
            'Kiểm tra WWDM_BRONZE, cần matches/ và telemetry/ trong '+str(root))
    pairs=[]
    for p in sorted((root/'matches').rglob('*.json')):
        rel=p.relative_to(root/'matches')
        t=root/'telemetry'/rel
        if t.is_file() and p.is_file() and all(x.resolve().is_relative_to(root) for x in (p,t)):
            pairs.append((p,t,rel))
    require(pairs and len(pairs)>=limit,'Không đủ cặp .json cùng tên và shard. Kiểm tra WWDM_BRONZE hoặc WWDM_LIMIT.')
    pairs=pairs[:limit or None]
    log('Replay offline:',len(pairs),'cặp từ',root)
    return cfg,pairs

def replay(d,pairs):
    import tempfile
    reasons='MATCH_JSON MATCH_ID ASSET TELEMETRY_JSON EMPTY SIZE REDIRECT AUTH TIMEOUT WRITE CHECKSUM MANIFEST SUMMARY RERUN EXTRA_GET OTHER'.split()
    for i in range(0,len(pairs),config.replay_batch):
        batch=pairs[i:i+config.replay_batch]
        log('Replay',i+1,'→',i+len(batch),'/',len(pairs))
        with tempfile.TemporaryDirectory() as tmp:
            for p,t,rel in batch:
                for sub,src in [('matches',p),('telemetry',t)]:
                    dst=Path(tmp)/sub/rel
                    dst.parent.mkdir(parents=True,exist_ok=True)
                    shutil.copyfile(src,dst)
                    dst.chmod(0o400)
            try:
                rc,out=offline(d,['go','test','-count=1','-v',f'-timeout={config.test_timeout_sec}s','-run','^TestLocalReplay003$','./cmd/collector'],
                               dict(WWDM_REPLAY=tmp,WWDM_LIMIT=str(len(batch))))
            except sp.TimeoutExpired:
                return False,'Replay timeout. Check fake clock, retries and cancellation.'
        markers=re.findall(r'(?m)^\s*REPLAY_OK pairs=(\d+)\s*$',out)
        if rc or markers!=[str(len(batch))] or '--- PASS: TestLocalReplay003 (' not in out or '--- SKIP:' in out:
            codes=sorted(set(re.findall(r'REPLAY_FAIL reason=([A-Z_]+)\b',out)).intersection(reasons))
            if 'panic:' in out: codes.append('PANIC')
            if 'timed out' in out: codes.append('TIMEOUT')
            if not markers and not codes: codes.append('MISSING_RESULT')
            return False,f'Replay failed after {i} verified pairs, batch size {len(batch)}, exit {rc}. Reasons: '+','.join(codes or ['COUNT_OR_STATUS'])+'. Fix production or replay harness, preserve all assertions. Add a synthetic regression test.'
    return True,f'Offline replay passed: {len(pairs)} pairs, checksum and zero-GET rerun.'

def call(*cmd,cap=False,env=ENV,cwd=ROOT):
    timeout = config.docker_timeout_sec if cmd[0] == 'docker' else None
    p=sp.run(cmd,env=env,cwd=cwd,check=True,timeout=timeout,stdout=sp.PIPE if cap else None)
    return p.stdout.decode().strip() if cap else None
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def read(p):return json.loads(p.read_bytes())
def rows(p):return [json.loads(line) for line in p.read_bytes().splitlines() if line.strip()]
def container(img,root,args,network=False,key=False):
    cmd=['docker','run','--rm','--user',f'{os.getuid()}:{os.getgid()}','-v',f'{root}:/data']
    if not network:cmd+=['--network','none']
    env=ENV.copy()
    if key:
        env['PUBG_API_KEY']=os.environ['PUBG_API_KEY']
        cmd+=['-e','PUBG_API_KEY']
    name='wwdm-'+os.urandom(8).hex()
    try:
        return sp.run([*cmd,'--name',name,img,*args,'--data-dir','/data'],env=env,
                      stdout=sp.DEVNULL,stderr=sp.DEVNULL,timeout=config.docker_timeout_sec).returncode
    except (sp.TimeoutExpired,KeyboardInterrupt):
        sp.run(['docker','rm','-f',name],env=ENV,capture_output=True,timeout=20)
        raise
def build(R):
    for x in ['tests/acceptance/task003_test.go','cmd/collector/replay_test.go','tasks/TASK-004.md','services/collector.md']:
        require((R/x).is_file(),'Thiếu '+x)
    call('docker','info','--format','{{.ServerVersion}}')
    df=next((x for x in ['Dockerfile','services/collector/Dockerfile'] if (R/x).is_file()),None)
    require(df,'Chưa tìm thấy Dockerfile collector.')
    with tempfile.TemporaryDirectory() as tmp:
        ctx=Path(tmp)/'build';ctx.mkdir()
        files=[R/df,R/'go.mod',R/'go.sum',R/'.dockerignore']
        for folder in ('cmd','internal','tests','pkg'):
            files+=list((R/folder).rglob('*.go'))
        for p in files:
            if not p.is_file():continue
            require(p.resolve()==p,'Không dùng symlink trong build context.')
            dest=ctx/p.relative_to(R);dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(p,dest)
        iid=Path(tmp)/'image'
        call('docker','build','--iidfile',str(iid),'-f',df,'.',cwd=ctx)
        img=iid.read_text().strip()
        data=Path(tmp)/'data';data.mkdir()
        (data/'ids.txt').write_text('m1\nm1\nm2\n')
        rc=container(img,data,['discover','--ids','/data/ids.txt','--shard',config.shard,'--run-id','smoke'])
        require(rc==0,'Docker discover thất bại. Kiểm tra ENTRYPOINT, mount và UID trong services/collector.md.')
        require([x['match_id'] for x in rows(data/'runs/smoke/ids.jsonl')]==['m1','m2'],'Snapshot smoke sai.')
    print('PASS Go + Docker discover offline. Chưa gọi PUBG.')
    return img
def verify(root,mid,shard=None):
    shard=shard or config.shard
    bronze=root/'bronze'
    def file(sub):return bronze/sub/shard/(mid+'.json')
    m=read(file('manifests'))
    require(m['status']=='complete' and m['match_id']==mid and m['shard']==shard,'Manifest sai.')
    paths=[file('matches'),file('telemetry')]
    for p,k in zip(paths,['match','telemetry']):
        require(p.stat().st_size==m[k+'_bytes'] and digest(p)==m[k+'_sha256'],'Checksum hoặc kích thước sai.')
    obj=read(paths[0])['data'];events=read(paths[1])
    require(obj['id']==mid and isinstance(events,list) and events and any(isinstance(e,dict) and e.get('_T') and e.get('_D') for e in events),'Schema sai.')
    squad=obj['attributes'].get('gameMode','').startswith('squad')
    def hit(e):
        if not isinstance(e,dict) or e.get('_T')!='LogPlayerTakeDamage' or not e.get('_D'):return False
        a=e.get('attacker') or {};v=e.get('victim') or {};loc=v.get('location') or {}
        return all(type(x) in (int,float) for x in (a.get('teamId'),v.get('teamId'),loc.get('x'),loc.get('y'),e.get('damage'))) and a['teamId']!=v['teamId'] and e['damage']>0
    return sum(p.stat().st_size for p in paths),len(events),squad,squad and any(map(hit,events)),m['match_sha256'],m['telemetry_sha256']

def tournament_evidence(root, tid):
    """Validate the single-match scope without logging response bodies or IDs."""
    run = root / 'runs' / 'live'
    matrix = read(run / 'capability.json')
    require(matrix.get('live_verification') == 'SAMPLE_COMPLETE', 'Mẫu live chưa hoàn chỉnh.')
    steps = {row['step']: row for row in matrix['steps']}
    counts = {}
    for step in ('listing', 'detail', 'match', 'telemetry'):
        row = steps[step]
        require(row['evidence'] == 'live' and row['requests'] == 1
                and row['http_status'] == {'200': 1} and row['succeeded'] == 1,
                'Thiếu bằng chứng live tại bước '+step)
        counts[step] = row['requests']
    snapshot = rows(run / 'ids.jsonl')
    require(len(snapshot) == 1 and snapshot[0]['shard'] == 'tournament'
            and snapshot[0]['source'] == 'tournament_live', 'Snapshot live sai phạm vi.')
    mid = snapshot[0]['match_id']
    require(re.fullmatch('[A-Za-z0-9_-]+', mid), 'ID trận không hợp lệ.')
    docs = root / 'bronze' / 'tournaments'
    listing = docs / 'listings' / 'live.json'
    detail = docs / 'details' / tid / 'live.json'
    for path in (listing, detail):
        sidecar = read(path.with_suffix('.manifest.json'))
        require(sidecar['evidence'] == 'live' and sidecar['sha256'] == digest(path)
                and sidecar['bytes'] == path.stat().st_size, 'Sidecar không khớp raw.')
    listed = {item['id'] for item in read(listing)['data']}
    tournament = read(detail)['data']
    matches = tournament['relationships']['matches']['data']
    require(tid in listed and tournament['id'] == tid and matches and matches[0]['id'] == mid,
            'Thiếu quan hệ giải và trận đã chọn.')
    sources = rows(root / 'snapshots' / 'live' / 'sources.jsonl')
    manifest = root / 'bronze' / 'manifests' / 'tournament' / (mid+'.json')
    require(len(sources) == 1 and sources[0]['match_id'] == mid
            and sources[0]['shard'] == 'tournament' and sources[0]['tournament_id'] == tid
            and sources[0]['manifest_sha256'] == digest(manifest), 'Provenance không khớp.')
    size, events, _, _, _, _ = verify(root, mid, 'tournament')
    return dict(requests=counts, tournaments=len(listed), linked_matches=len({x['id'] for x in matches}),
                pairs=1, pair_bytes=size, events=events, manifest_sha256=digest(manifest))


def tournament_status(root):
    """Show only the four known stages and numeric counters, never upstream messages."""
    path = root/'runs/live/capability.json'
    if not path.is_file():
        return {}
    steps = {row['step']: row for row in read(path)['steps']}
    return {step: {code: n for code, n in steps[step]['http_status'].items()
                   if re.fullmatch(r'[1-5][0-9]{2}|no_response', code) and type(n) is int}
            for step in ('listing', 'detail', 'match', 'telemetry') if step in steps}


def tournament_live(tid):
    """Explicit bounded pilot. Never repeat live calls on run, resume or apply."""
    require(re.fullmatch('[a-zA-Z0-9_-]+', tid), 'Mã giải không hợp lệ.')
    key = os.getenv('PUBG_API_KEY','').strip()
    require(key, 'Thiếu PUBG_API_KEY trong môi trường hoặc .env.')
    base = head(ROOT)
    require(not git(ROOT,'status','--porcelain','-uall'), 'Cần working tree sạch để kiểm tra đúng HEAD.')
    parent = (Path.home()/'wwdm-collection'/'pilot-005').resolve()
    require(not parent.is_relative_to(ROOT), 'Dữ liệu phải ngoài repo.')
    parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=HOME) as tmp:
        source = Path(tmp)/'build'
        clone(ROOT,source,base)
        binary = Path(tmp)/'collector'
        rc, _ = offline(source,['go','build','-o',str(binary),'./cmd/collector'])
        require(rc == 0, 'Build collector lỗi.')
        rc, _ = offline(source,['go','test','-count=1','./...'])
        require(rc == 0, 'Regression offline lỗi, chưa gọi API.')
        stamp = datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
        root = Path(tempfile.mkdtemp(prefix=stamp+'-',dir=parent))
        log('TASK-005 live · 1 giải, 1 trận, tối đa 4 GET ·',root)
        args = [str(binary),'tournaments','--live','--tournament-id',tid,
                '--run-id','live','--data-dir',str(root)]
        # Deliberately exclude client output, proxy config and secrets from the audit.
        proc = sp.run(args, cwd=tmp, env={'PUBG_API_KEY':key}, timeout=300,
                      stdin=sp.DEVNULL, stdout=sp.DEVNULL, stderr=sp.DEVNULL)
        log('HTTP theo bước',tournament_status(root))
        require(proc.returncode == 0, 'Collector live lỗi. Xem runs/live/capability.json ngoài Git.')
        evidence = tournament_evidence(root,tid)
        shutil.copyfile(root/'runs/live/ids.jsonl',root/'snapshot.jsonl')
        (source/'audit_probe.go').write_text(OFFLINE_PROBE)
        rc, out = offline(source,['go','run','-buildvcs=false','audit_probe.go',str(root),'1'])
        require(rc == 0, 'Rerun offline lỗi.')
        probe = json.loads(out)
        require(probe['ok'] and probe['gets'] == probe['other_http'] == 0
                and probe['skipped'] == 1 and evidence == tournament_evidence(root,tid),
                'Rerun không giữ nguyên cặp Bronze hoặc có request.')
        evidence.update(sha=base, utc=stamp, rerun=probe)
        (root/'audit.json').write_text(json.dumps(evidence,indent=2)+'\n')
        log('LIVE PASS',json.dumps(evidence))


def pilot(img,base):
    """Reuse the snapshot and data root across interruptions, never rerun completed stages."""
    utc=get('utc') or save('utc',datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ'))
    root=Path(config.pilot_dir)/utc
    require(not root.resolve().is_relative_to(ROOT),'Data root phải ngoài repo.')
    root.mkdir(parents=True,exist_ok=True)
    log('Pilot',root)
    save('pilot-dir',str(root))
    seed=config.seed
    def run_id(label):
        return label+'-'+os.urandom(6).hex()
    disc=get('discovery')
    if not disc:
        require(os.getenv('PUBG_API_KEY','').strip(),'Đặt PUBG_API_KEY trong .env hoặc shell rồi resume.')
        name=run_id('discover')
        rc=container(img,root,['discover','--live','--shard',config.shard,'--run-id',name],True,True)
        require(rc==0,f'Discover exit {rc}. Kiểm tra key, DNS, HTTPS và quota rồi resume.')
        path=root/'runs'/name/'ids.jsonl'
        disc=save('discovery',[name,digest(path)])
    path=root/'runs'/disc[0]/'ids.jsonl'
    require(digest(path)==disc[1],'Snapshot thay đổi.')
    items={}
    for row in rows(path):
        mid=row['match_id']
        require(row['shard']==config.shard and re.fullmatch('[A-Za-z0-9_-]+',mid),'Sai ID hoặc shard.')
        items[mid]=row
    ids=sorted(items)
    random.Random(seed).shuffle(ids)
    require(ids,'Không có ID khả dụng.')
    good={};errors=Counter();tested=0;retries=0;elapsed=0;recovered=0
    facts=[]
    def collect(batch,label,network):
        saved=get(label)
        if saved:
            name,seconds,h1,h2=saved
        else:
            name=run_id(label)
            path=root/(name+'.jsonl')
            path.write_text(''.join(json.dumps(items[x])+'\n' for x in batch))
            log(label,len(batch),'ID', 'online' if network else 'offline')
            start=time.monotonic()
            rc=container(img,root,['collect','--snapshot','/data/'+path.name,'--run-id',name,'--workers',str(config.workers)],network)
            seconds=round(time.monotonic()-start,3)
            require(rc in (0,1),f'Collect exit {rc}. Kiểm tra Docker, mount và CLI.')
        folder=root/'runs'/name
        spath=folder/'summary.json';rpath=folder/'results.jsonl'
        require(spath.is_file() and rpath.is_file(),'Thiếu summary/results. Kiểm tra Docker và dung lượng rồi resume.')
        if saved:require([digest(spath),digest(rpath)]==[h1,h2],'Checkpoint đã thay đổi.')
        summary=read(spath);result=rows(rpath)
        counts=Counter(x['outcome'] for x in result)
        require(set(counts)<={'complete','skipped','failed','pending'} and len(result)==len(batch)
                and {x['match_id'] for x in result}==set(batch)
                and all(summary[k]==counts[k] for k in ('complete','skipped','failed','pending'))
                and summary['unique_ids']==len(batch) and summary['attempted']==counts['complete']+counts['failed'],
                'Summary và results không khớp.')
        if not saved:
            require((rc==0)==(counts['failed']+counts['pending']==0),'Exit code sai.')
        require(not counts['pending'],'Batch bị ngắt. Resume dùng lại data root.')
        if network:
            if counts['complete']+counts['skipped']==0:
                stages=Counter(x.get('stage') if x.get('stage') in ('match','telemetry','manifest','storage','validate','download','write') else 'other' for x in result)
                raise RuntimeError('Cả batch thất bại '+str(dict(stages))+'. Kiểm tra kết nối hoặc collector rồi resume.')
        else:
            require(counts['skipped']==len(batch) and all(x.get('attempts')==0 for x in result),'Rerun không đạt skipped, attempts=0.')
        if not saved:save(label,[name,seconds,digest(spath),digest(rpath)])
        return result,summary,seconds
    while tested<min(len(ids),150) and len(good)<100:
        size=1 if tested==0 else 10 if tested==1 else 100-len(good)
        batch=ids[tested:min(tested+size,150)]
        tested+=len(batch)
        result,summary,seconds=collect(batch,'cold-'+str(tested),True)
        elapsed+=seconds
        retries+=summary.get('retries') or 0
        if 'retries' not in summary:save('missing-retries',True)
        for row in result:
            if row['outcome'] in ('complete','skipped'):
                mid=row['match_id']
                good[mid]=verify(root,mid)
                recovered+=int(row['outcome']=='skipped')
            else:
                stage=row.get('stage')
                errors[stage if stage in ('match','telemetry','manifest','storage','validate','download','write') else 'other']+=1
        facts.append(dict(selected=len(batch),complete=summary['complete'],skipped=summary['skipped'],
                          failed=summary['failed'],seconds=seconds))
        log('Verified',len(good),'/',tested)
    result,_,rerun_seconds=collect(sorted(good),'rerun',False)
    for mid,v in good.items():require(verify(root,mid)==v,'Checksum thay đổi sau rerun.')
    sizes=sorted(v[0] for v in good.values())
    squad=sum(v[2] for v in good.values());hits=sum(v[3] for v in good.values())
    decision='GO' if len(good)==100 and hits else 'REDUCE_SCOPE'
    evidence=dict(utc=utc,commit=base,shard=config.shard,seed=seed,workers=config.workers,image=img,
        available=len(ids),selected=tested,verified=len(good),reused=recovered,
        failed_by_stage=dict(errors),batches=facts,events=sum(v[1] for v in good.values()),
        squad=squad,squad_with_located_enemy_hit=hits,rerun_skipped=len(result),
        zero_attempts=True,rerun_network=False,checksums_unchanged=True,
        retries=None if get('missing-retries') else retries,collect_seconds=round(elapsed,3),
        rerun_seconds=rerun_seconds,pair_bytes_p50=statistics.median(sizes),
        pair_bytes_p95=sizes[math.ceil(.95*len(sizes))-1],
        estimated_bytes_10000_pairs=round(statistics.mean(sizes)*10000),recommendation=decision,
        limitations='No HTTP instrumentation. GET counts and RPM unavailable. attempts from collector. Times cover completed collect batches only, excluding discovery and interrupted runs. Squad proxy requires timestamp, distinct teams, positive damage and victim x/y, not proof of rule accuracy.')
    return save('evidence',evidence)

# Built only in a temporary clone at the collection SHA. No HTTP request can leave
# this transport, even if a pair unexpectedly needs repair.
OFFLINE_PROBE = r"""
package main

import (
    "context"
    "encoding/json"
    "errors"
    "net/http"
    "os"
    "strconv"
    "sync/atomic"

    "github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/collector"
    "github.com/Loveisabeautifulpain/Winner-Winner-Data-Miner/internal/discovery"
)

type counter struct { gets, other atomic.Int64 }
func (c *counter) RoundTrip(req *http.Request) (*http.Response, error) {
    if req.Method == http.MethodGet { c.gets.Add(1) } else { c.other.Add(1) }
    return nil, errors.New("offline audit")
}

func main() {
    root := os.Args[1]
    workers, err := strconv.Atoi(os.Args[2])
    if err != nil || workers < 1 { os.Exit(2) }
    data, err := os.ReadFile(root+"/snapshot.jsonl")
    if err != nil { os.Exit(2) }
    records, err := discovery.ParseSnapshot(data)
    if err != nil { os.Exit(2) }
    c := new(counter)
    report, err := collector.Run(context.Background(), records, root, "audit",
        collector.Options{Workers: workers, Transport: c})
    json.NewEncoder(os.Stdout).Encode(map[string]any{
        "gets": c.gets.Load(), "other_http": c.other.Load(),
        "skipped": report.Summary.Skipped, "ok": err == nil,
    })
}
"""


def valid_time(value):
    if not isinstance(value, str):
        return False
    # Python 3.10 accepts only three or six fractional digits. Normalize a
    # temporary copy for validation only, never change stored event times.
    if '.' in value:
        value = re.sub(r'\.(\d+)(?=Z$|[+-]\d\d:\d\d$)',
                       lambda m: '.' + m[1][:6].ljust(6, '0'), value)
    try:
        return datetime.fromisoformat(value.removesuffix('Z') + ('+00:00' if value.endswith('Z') else '')).tzinfo is not None
    except ValueError:
        return False


def count_fields(events, totals, squad):
    hits = missing = unknown = 0
    def number(x):
        return type(x) in (float, int) and math.isfinite(x)

    for e in events:
        if not isinstance(e, dict):
            e = {}
        kind = e.get('_T')
        if not isinstance(kind, str) or not re.fullmatch('Log[A-Za-z0-9]{1,64}', kind):
            kind = 'other'
        counts = totals.setdefault(kind, Counter())
        counts['n'] += 1
        timed = valid_time(e.get('_D'))
        counts['timestamp'] += timed
        teams = {}
        victim_xy = False
        for role in ('attacker', 'victim', 'character', 'killer', 'reviver', 'finisher', 'dBNOMaker'):
            if role not in e and not (kind == 'LogPlayerTakeDamage' and role in ('attacker','victim')):
                continue
            actor = e.get(role)
            actor = actor if isinstance(actor, dict) else {}
            team = actor.get('teamId')
            loc = actor.get('location')
            xy = isinstance(loc, dict) and number(loc.get('x')) and number(loc.get('y'))
            if type(team) is int:
                teams[role] = team
            counts[role+'_team'] += role in teams
            counts[role+'_xy'] += xy
            if role == 'victim':
                victim_xy = xy
        if kind != 'LogPlayerTakeDamage' or not number(e.get('damage')) or e['damage'] <= 0:
            continue
        if 'attacker' not in teams or 'victim' not in teams:
            unknown += 1
            squad['unknown_team_without_attacker'] += e.get('attacker') is None
        elif teams['attacker'] != teams['victim']:
            hits += 1
            missing += not (timed and victim_xy)
    squad['matches'] += 1
    squad['positive_damage_unknown_team'] += unknown
    squad['opposing_hits'] += hits
    squad['hits_missing_time_or_victim_xy'] += missing
    squad['no_opposing_hits'] += not hits
    squad['all_hits_timed_located'] += hits > 0 and missing == 0
    squad['also_no_unknown_team'] += hits > 0 and missing == 0 and unknown == 0


def audit_pilot(base, evidence):
    require(evidence and evidence['commit'] == base and evidence['shard'] == config.shard
            and evidence['workers'] == config.workers, 'Thiếu evidence hoặc sai baseline pilot.')
    root = Path(get('pilot-dir'))
    require(root.resolve() == Path(config.pilot_dir)/get('utc') and not root.resolve().is_relative_to(ROOT),
            'Sai data root pilot.')
    label, _, summary_hash, results_hash = get('rerun')
    prior = root/'runs'/label
    require(digest(prior/'summary.json') == summary_hash and digest(prior/'results.jsonl') == results_hash,
            'Checkpoint rerun đã thay đổi.')
    totals, modes = {}, {}
    with tempfile.TemporaryDirectory() as tmp:
        data = Path(tmp)/'data'
        data.mkdir()
        snapshot = data/'snapshot.jsonl'
        shutil.copyfile(root/(label+'.jsonl'), snapshot)
        ids = [r['match_id'] for r in rows(snapshot) if r['shard'] == config.shard]
        require(len(ids) == len(set(ids)) == len(rows(snapshot)) == evidence['verified'] > 0
                and ids == sorted(r['match_id'] for r in rows(prior/'results.jsonl'))
                and all(re.fullmatch('[A-Za-z0-9_-]+', x) for x in ids), 'Snapshot rerun không khớp.')
        hashes = {}
        for sub in ('matches','telemetry','manifests'):
            folder = Path('bronze')/sub/config.shard
            (data/folder).mkdir(parents=True)
            for mid in ids:
                rel = folder/(mid+'.json')
                require((root/rel).resolve() == root/rel, 'Symlink trong Bronze.')
                shutil.copyfile(root/rel, data/rel)
                hashes[rel] = digest(data/rel)
        src = Path(tmp)/'src'
        clone(ROOT, src, base)
        (src/'audit_probe.go').write_text(OFFLINE_PROBE)
        rc, out = offline(src, ['go','run','-buildvcs=false','audit_probe.go',str(data),str(config.workers)])
        require(rc == 0, 'Không chạy được probe Go offline. Kiểm tra PATH và unshare.')
        probe = json.loads(out)
        require(probe['ok'] and probe['gets'] == probe['other_http'] == 0 and probe['skipped'] == len(ids),
                'Rerun offline không đạt. GET='+str(probe['gets']))
        log('HTTP probe offline', probe)
        for i, mid in enumerate(ids, 1):
            bronze = data/'bronze'
            def file(sub):
                return bronze/sub/config.shard/(mid+'.json')
            manifest = read(file('manifests'))
            require(manifest['match_id'] == mid and manifest['shard'] == config.shard
                    and manifest['status'] == 'complete'
                    and digest(file('matches')) == manifest['match_sha256']
                    and digest(file('telemetry')) == manifest['telemetry_sha256'], 'Sai checksum Bronze.')
            mode = read(file('matches'))['data']['attributes'].get('gameMode')
            mode = mode if mode in ('squad','squad-fpp') else 'other'
            count_fields(read(file('telemetry')), totals, modes.setdefault(mode, Counter()))
            if i % 10 == 0:
                log('Coverage', i, '/', len(ids))
        require(all(digest(data/p) == h == digest(root/p) for p,h in hashes.items()), 'Bronze thay đổi.')
        require(sum(c['n'] for c in totals.values()) == evidence['events'], 'Sai tổng event.')
    coverage = {}
    for kind, counts in sorted(totals.items()):
        n = counts.pop('n')
        coverage[kind] = dict(n=n, fields={k:[v,round(100*v/n,4)] for k,v in counts.items()})
    return dict(offline_probe=probe, checksums_unchanged=True, modes=modes, coverage=coverage,
        method='Separate offline replay of saved rerun snapshot on copied Bronze at collection SHA. '
        'Injected blocking HTTP RoundTripper counts GET calls, network namespace isolated. '
        'Each field=[count,percent] of all n events of that type. Timestamp parses with timezone, '
        'teamId integer, xy finite. Role fields measured when applicable. '
        'Per mode: opposing hits are positive damage between known distinct teams. '
        'all_hits_timed_located counts matches with hits and no missing timestamp or victim xy on those hits. '
        'also_no_unknown_team additionally excludes any positive damage with unknown team (including environmental). '
        'unknown_team_without_attacker is the subset with null/absent attacker, not necessarily corrupt data. '
        'Report both fractions over all squad and squad-fpp matches, including no-hit matches. '
        'These are completeness diagnostics, not a new acceptance threshold or proof of rule accuracy.')


def workspace_snapshot():
    """Pin both staged state and the contents of all local changes, including new files."""
    status = git(ROOT, 'status', '--porcelain=v1', '-z', '-uall', '--no-renames', raw=True)
    files = {}
    for entry in status.split(b'\0'):
        if not entry:
            continue
        path = os.fsdecode(entry[3:])
        f = ROOT / path
        require(entry[:2] in (b' M', b'??') and f.is_file() and not f.is_symlink()
                and f.resolve().is_relative_to(ROOT), 'Thay đổi ngoài snapshot '+path)
        files[path] = [entry[:2].decode(), f.stat().st_mode, digest(f)]
    return dict(head=head(ROOT), branch=git(ROOT,'branch','--show-current'), files=files)


def workspace_ready():
    if imported_workspace is None:
        return clean(ROOT)
    return workspace_snapshot() == imported_workspace


imported_workspace = None
SPARK_SMOKE = """
import tempfile,sys
from pyspark.sql import SparkSession
s=SparkSession.builder.master('local[2]').appName('wwdm-smoke').getOrCreate()
try:
    with tempfile.TemporaryDirectory() as d:
        s.createDataFrame([(1,),(2,)],['x']).write.parquet(d+'/out')
        s.read.parquet(d+'/out').createOrReplaceTempView('sample')
        assert s.sql('select sum(x) from sample').first()[0]==3
        if 'WWDM_KAFKA' in os.environ:
            probe = (s.readStream.format('kafka').option('kafka.bootstrap.servers', os.environ['WWDM_KAFKA'])
                     .option('subscribe','offline-probe').option('startingOffsets','earliest').load())
            query = (probe.select('value').writeStream.format('memory').queryName('probe')
                     .option('checkpointLocation',d+'/checkpoint').trigger(availableNow=True).start())
            try:
                assert query.awaitTermination(90)
                assert bytes(s.table('probe').first()[0]) == b'fixture'
            finally:
                query.stop()
            print('KAFKA_SPARK_OK', flush=True)
        print('PARQUET_OK',sys.version,s.version,s.sparkContext._jvm.java.lang.System.getProperty('java.version'),
              s.sparkContext._jvm.scala.util.Properties.versionNumberString())
finally:
    s.stop()
"""


def preflight():
    for tool in ['git','claude','codex','agy','go','gofmt','unshare']+(['docker'] if TASK=='004' or python_profile() else []):
        require(shutil.which(tool),'Thiếu '+tool+' trong WSL PATH')
    require(workspace_ready(),'Kiểm tra git status. Để các thay đổi riêng ngoài bản chạy. tools/wwdm.py được phép chưa commit.')
    for x in ('AGENTS.md','CLAUDE.md','GEMINI.md',f'tasks/TASK-{TASK}.md','go.mod','cmd/collector'):
        require((ROOT/x).exists(),'Thiếu '+x)
    required = PROFILE.requires if PROFILE else ['tests/acceptance/task003_test.go']
    for name in required:
        require((ROOT/name).is_file(), 'Thiếu đầu vào '+name)
    require(not (ROOT/QA).exists(),'Đã có '+QA+'. Kiểm tra status hoặc bản đã áp dụng.')
    runtime_checks()


def runtime_checks():
    rc,out=offline(ROOT,['go','version'])
    require(rc==0 and 'go version' in out,'Cần Go và unshare -Urn trong WSL. '+out[:250])
    print(out.strip())
    for tool in ('claude','codex','agy'):
        call(tool,'--version')
    if python_profile():
        prepare_python()
    if PROFILE and PROFILE.scope:log(PROFILE.scope)
    if TASK=='004':log('PUBG_API_KEY', 'đã cấu hình' if os.getenv('PUBG_API_KEY', '').strip() else 'chưa cấu hình, check vẫn chạy được')

def qa_code(d,new,k,old,feedback):
    staged=get(k+'-suite')
    if not staged:
        q=fresh(d,new,k+'-qa')
        if old:(q/QA).write_text(old)
        focus=PROFILE.qa_focus
        if python_profile():
            policy = ('Use WWDM_REAL_ROOT for acceptance. Print REAL016 on a fresh line with flush=True. '
                      'Synthetic fixtures for negative cases only.' if TASK=='016' else
                      'Print concise synthetic metrics prefixed EVIDENCE for the lead. Use synthetic data only.')
            text=agent(k+'-design','agy',q,f"""Independent QA. Read GEMINI.md and docs/testing/test-strategy.md.
Before inspecting implementation derive expected values from AC and fixtures. No writes or tests.
Return exactly one fenced python code block with the complete {QA} using unittest, absolute imports from repo root.
Preserve prior QA coverage in the existing file and extend for required fixes. Controller runs unittest discover. {policy} Use temp directories, no skips. Test {focus}.
Prior feedback follows.\n"""+feedback)
            blocks=re.findall(r'```(?:python|py)[ \t]*\n(.*?)\n```',text,re.S)
            require(len(blocks)==1 and 'def test_' in blocks[0],'Thiếu QA Python hợp lệ.')
        else:
            text=agent(k+'-design','agy',q,f"""Independent QA. Read GEMINI.md and docs/testing/test-strategy.md.
Derive expected outcomes independently. Read only. Return one fenced go block for {QA}.
Match the existing package. Prefix all tests TestTask{TASK}. Preserve existing tests.
Cover the assigned acceptance criteria and {focus}. Synthetic fixtures, injected mocks or loopback only.
Feedback follows.\n"""+feedback)
            blocks=re.findall(r'```(?:go|golang)?[ \t]*\n(.*?)\n```',text,re.S)
            require(len(blocks)==1 and 'func TestTask'+TASK in blocks[0],'Thiếu QA test hợp lệ.')
        require(not (q/QA).is_symlink() and (q/QA).resolve().is_relative_to(q),'QA path sai.')
        (q/QA).write_text(blocks[0]+'\n')
        sha=snapshot(q,new,True)
        require(sha!=new,'Không có test QA.')
        staged=save(k+'-suite',[str(q),sha])
    q=Path(staged[0]);ensure(q,staged[1])
    ok,proof=testing(q,k+'-tests')
    return q,staged[1],ok,proof

def execute(base,pairs=(),evidence=None):
    prev=ROOT;sha=base;old='';feedback='';mode='FIX'
    pilot_task=TASK=='004'
    facts=json.dumps(evidence,ensure_ascii=False,indent=2) if pilot_task else ''
    for i in range(1,config.max_rounds+1):
        k='r'+str(i)
        impl=get(k+'-dev')
        if not impl:
            if mode=='FIX':
                d=fresh(prev,sha,k+'-dev')
                if pilot_task:
                    (d/'reports').mkdir(exist_ok=True)
                    require((d/QA).resolve().is_relative_to(d),'Sai đường dẫn report.')
                    prompt="""Claude Code. Read CLAUDE.md. Only write reports/pilot.md in Vietnamese.
The controller ran the approved collector. Reconcile AC1–4 including sample and batch sizes,
event count, bytes, retries, performance, squad proxy fraction, decision with rationale,
uncertainties and unavailable metrics. Only offline_audit measures GET on a separate isolated replay, never on the original live run.
Use offline_audit if present for AC3. Report field coverage by event type and role with denominators,
including squad completeness diagnostics. Do not claim a full rule test or invent thresholds.
No raw data, links, keys or local paths. No code changes. End READY.
Controller measurements follow.\n"""+facts+'\nPrior feedback:\n'
                else:prompt=PROFILE.prompt(TASK)
                msg=agent(k+'-dev','claude',d,prompt+feedback)
                verdict(msg,['READY'])
                if pilot_task:
                    file=d/QA
                    require(file.is_file() and not file.is_symlink() and 0<file.stat().st_size<60000,'Thiếu báo cáo hợp lệ.')
                    body=file.read_text()
                    secret=os.environ.get('PUBG_API_KEY','')
                    require((not secret or secret not in body) and not re.search(r'https?://|account\.[0-9a-f]{12}|Bearer\s+\S+',body,re.I),'Báo cáo có dữ liệu nhạy cảm.')
                new=snapshot(d,sha)
                require(new!=sha,'Claude chưa tạo thay đổi. Kiểm tra log.')
                impl=[str(d),new,msg]
            else:impl=get('r'+str(i-1)+'-dev')
            save(k+'-dev',impl)
        folder,new,msg=impl;d=Path(folder);ensure(d,new)
        # Spark reruns the previous cases as part of the updated acceptance suite.
        if old and not spark_profile() and not get(k+'-previous'):
            prior=fresh(d,new,k+'-previous');(prior/QA).write_text(old)
            rc,detail=offline(prior,qa_command())
            save(k+'-previous',trim(report(k+'-previous',f'Previous QA exit={rc}\n'+detail),3500))
        if old and get(k+'-previous'):feedback+='\n'+get(k+'-previous')
        def review():
            if get(k+'-review'):return get(k+'-review')
            r=agent(k+'-review','codex',d,f"""Tech lead, read docs/workflow/review.md.
Read only. Review git diff {base}..{new} for the assigned criteria, regressions, safety and evidence.
For pilot audit calculations, caveats and disclosure. Give specific fixes with file and line.
End exactly CODE_OK or CODE_FIX. Evidence and previous feedback follow.\n"""+facts+feedback)
            verdict(r,['CODE_OK','CODE_FIX']);ensure(d,new)
            return save(k+'-review',r)
        def qa():
            if get(k+'-qa'):return get(k+'-qa')
            if pilot_task:
                q=fresh(d,new,k+'-qa');qsha=new
                plan=get(k+'-plan')
                if not plan:
                    plan=agent(k+'-design','agy',fresh(ROOT,base,k+'-plan'),"""Independent QA. Read GEMINI.md. Read only.
Derive expected ratios, batch totals, decision and checks from controller measurements before seeing report.
State limitations and arithmetic. End PLAN_READY.\n"""+facts)
                    verdict(plan,['PLAN_READY']);save(k+'-plan',plan)
                ok=True;proof=facts+'\nIndependent expectations:\n'+plan
            else:q,qsha,ok,proof=qa_code(d,new,k,old,feedback)
            qr=agent(k+'-qa','agy',q,f"""Independent QA. Read GEMINI.md and {QA}, read only.
Verify the assigned criteria for {new}, QA {qsha}. Cross-check expectations and measurements. Flag unsupported claims,
do not invent missing tests. Last line QA_PASS, QA_FAIL or QA_GAP.\n"""+proof+'\n'+feedback)
            verdict(qr,['QA_PASS','QA_FAIL','QA_GAP']);ensure(q,qsha)
            return save(k+'-qa',[str(q),qsha,ok,proof,qr])
        # A rejected Spark head cannot be approved. Preserve any staged QA
        # for the next revision without retrying an expensive rejected run.
        if spark_profile() and not get(k+'-qa') and not get(k+'-lead'):
            rev = review()
            if rev.endswith('CODE_FIX'):
                staged = get(k+'-suite')
                if staged:
                    suite = Path(staged[0])
                    ensure(suite, staged[1])
                    old = (suite/QA).read_text()
                log(k, 'CODE_FIX · chưa chạy đủ QA, chuyển sửa trên', new)
                prev,sha,feedback,mode = d,new,rev,'FIX'
                continue
        with futures.ThreadPoolExecutor(2) as pool:
            a,b=pool.submit(review),pool.submit(qa)
            rev=a.result();folder,qsha,ok,proof,qr=b.result()
        q=Path(folder);ensure(q,qsha);ensure(d,new)
        if not pilot_task:old=(q/QA).read_text()
        can=ok and rev.endswith('CODE_OK') and qr.endswith('QA_PASS')
        final=get(k+'-lead')
        if can and TASK=='003':
            result=get(k+'-replay') or save(k+'-replay',replay(fresh(q,qsha,k+'-offline'),pairs))
            can,note=result;proof=note+'\n'+proof
            if not can:final=save(k+'-lead',report(k+'-lead',note+'\nFIX'))
        if not final:
            final=agent(k+'-lead','codex',q,f"""Final lead. Read docs/workflow/review.md. Read only.
Consolidate git diff {base}..{qsha}, assigned criteria, QA and prior findings. Identify owner and concrete fixes.
APPROVE eligible={can}. FIX for implementation/report, RETEST for QA only, BLOCKED for owner.
End with exactly one of APPROVE, FIX, RETEST, BLOCKED.
Claude: {trim(msg,3200)}
Review: {rev}
QA: {qr}
Previous tests: {get(k+'-previous')}
Controller evidence: {proof}""")
            verdict(final,['APPROVE','FIX','RETEST'])
            if not can and final.endswith('APPROVE'):
                final=report(k+'-lead',rev+'\n'+qr+'\n'+trim(proof,2200)+'\nFIX')
            save(k+'-lead',final)
        print(final,flush=True);ensure(q,qsha)
        if final.endswith('APPROVE'):
            require(can and head(ROOT)==get('base') and workspace_ready(),'Kiểm tra HEAD, repo hoặc evidence.')
            patch=git(q,'diff','--binary',base,qsha,raw=True)
            git(ROOT,'apply','--check','-',inp=patch)
            patch_path().write_bytes(patch)
            if TASK=='003':save('replay-proof',[qsha,len(pairs)])
            save('approved',[new,qsha,hashlib.sha256(patch).hexdigest()])
            log(f'APPROVE · python3 tools/wwdm.py {TASK} apply')
            return
        prev,sha,feedback,mode=d,new,trim(final,7000),final.splitlines()[-1]
    raise RuntimeError(f'Đã hết {config.max_rounds} vòng. Xem review và kết luận vòng cuối nếu có.')

def patch_path():return HOME/f'TASK-{TASK}.patch'

def matches_profile(saved, legacy):
    current = asdict(PROFILE)
    if legacy and saved and 'implementation' in saved:
        # Old prompts moved into the task document. Preserve all execution boundaries.
        return all(saved.get(k)==v for k,v in current.items() if k not in ('scope','qa_focus'))
    return saved == current


def dispatch(op, report_only=False, extend=False):
    global config, imported_workspace, QA, PROFILE
    imported = get('imported-run')
    imported_workspace = None
    base=get('base');approved=get('approved')
    if op in ('run','resume','apply') and base and get('task-spec'):
        require(get('task-spec')==specification(TASK) and get('task-sha256')==spec_hash(TASK),
                'Đặc tả khác checkpoint. Kiểm tra Markdown trước khi tiếp tục.')
    if imported:
        require(TASK == '005' and get('baseline') and get('r4-suite'), 'Checkpoint nhập không hợp lệ.')
        require(op in ('status','resume','apply'), 'Checkpoint đã nhập. Dùng status, resume hoặc apply.')
        imported_workspace = imported['workspace']
        QA = 'tests/acceptance/task005_live_test.go'
        if op == 'status':
            log('Baseline nguồn', imported['base'], imported['branch'])
        else:
            require(matches_profile(imported['destination-profile'], legacy=True), 'Cấu hình repo đích đã đổi.')
            folder, sha = get('r4-suite')
            suite = Path(folder)
            require(suite.resolve().parent == HOME, 'Clone QA ngoài checkpoint.')
            ensure(suite, sha)
    if PROFILE and op in ('run','resume','apply') and base:
        saved_profile = get('go-profile')
        require(matches_profile(saved_profile, legacy=not get('task-spec')) or (saved_profile is None and TASK in ('002','003')),
                'Cấu hình task khác checkpoint. Khôi phục cấu hình ban đầu.')
    if report_only:
        require(TASK == '004' and op == 'resume' and base and get('baseline')
                and get('evidence') and get('offline-audit'),
                'Cần checkpoint pilot hoàn tất và 004 audit trước khi tiếp tục báo cáo.')
    if base and op != 'check':
        # Legacy runs used fixed defaults and stored replay inputs separately.
        saved = get('settings')
        config = Settings(**saved) if saved else Settings.read({})
    elif op in ('check', 'run'):
        config = Settings.read(os.environ)
    if TASK == '004' and op in ('check', 'run', 'resume'):
        require(not Path(config.pilot_dir).is_relative_to(ROOT), 'WWDM_PILOT_DIR phải ngoài repo.')
    if op == 'audit':
        require(TASK == '004' and base and get('evidence') and not approved, 'Cần pilot 004 đã thu thập, chưa duyệt.')
        require(head(ROOT) == base and clean(ROOT) and get('branch') == git(ROOT,'branch','--show-current'),
                'Sai branch, HEAD hoặc working tree.')
        audit = audit_pilot(base, get('evidence'))
        save('offline-audit', audit)
        log('Đã lưu số liệu offline.', audit['modes'])
        return
    if op=='status':
        if get('task-sha256') and get('task-sha256')!=spec_hash(TASK):log('Đặc tả khác checkpoint.')
        print('HEAD ban đầu',base,'· branch',get('branch'))
        audit = get('offline-audit')
        if audit:
            print('Offline audit', audit['offline_probe'], '· event types', len(audit['coverage']))
        for key in ['phase','pilot-dir','evidence','replay-proof','approved','applied','error']:
            if get(key):print(key,get(key))
        for i in range(1,config.max_rounds+1):
            k='r'+str(i)
            completed=[x for x in ('dev','review','suite','qa','replay','lead') if get(k+'-'+x)]
            started=[x for x in ('dev','review','design','qa','lead') if get(k+'-'+x+'-started') and not get(k+'-'+x+'-finished')]
            if completed or started:print(k,'đã xong',completed,'chưa kết thúc',started)
            if get(k+'-lead'):print(get(k+'-lead'))
        if approved:print(git(ROOT,'apply','--stat','-',inp=patch_path().read_bytes()))
        return
    if op=='apply':
        require(approved,'Chưa APPROVE.')
        patch=patch_path().read_bytes()
        require(hashlib.sha256(patch).hexdigest()==approved[2],'Patch thay đổi.')
        require(git(ROOT,'branch','--show-current')==get('branch'),'Quay lại branch đã chạy.')
        if sp.run(['git','apply','--reverse','--check','-'],env=ENV,input=patch,capture_output=True).returncode==0:
            log('Patch đã có trong working tree.');return
        require(base==head(ROOT) and workspace_ready(),'Cần HEAD ban đầu và working tree sạch.')
        git(ROOT,'apply','--check','-',inp=patch)
        git(ROOT,'apply','-',inp=patch)
        save('applied',True);save('phase','APPLIED')
        log('Đã apply vào working tree. Git do bạn xử lý.');return
    if approved and op!='check':
        log('Đã duyệt. Dùng status hoặc apply.');return
    if op=='resume':require(base,'Chưa chạy run.')
    if base and op!='check':
        require(head(ROOT)==base and get('branch')==git(ROOT,'branch','--show-current'),'HEAD hoặc branch thay đổi.')
    if TASK=='016':
        selected = snapshot016()
        if base and op!='check':
            require(selected==get('snapshot016'), 'Snapshot khác checkpoint.')
        log('Steam Bronze đã xác minh:',selected['matches'],'trận,',selected['events'],'sự kiện')
    preflight()
    current=head(ROOT)
    if op!='check' and not base:
        if TASK=='016':
            save('snapshot016',selected)
        save('task-spec', specification(TASK))
        save('task-sha256', spec_hash(TASK))
        if PROFILE:save('go-profile', asdict(PROFILE))
        save('settings', asdict(config))
        base=current;save('branch',git(ROOT,'branch','--show-current'));save('base',base)
    pairs=[];evidence=get('evidence')
    if TASK=='003':
        cfg,pairs=inputs()
        if op!='check':save('inputs',cfg)
    if op=='check' or not get('baseline'):
        if op!='check':save('phase','BASELINE')
        with tempfile.TemporaryDirectory(dir=HOME) as tmp:
            d=Path(tmp)/'baseline';clone(ROOT,d,current)
            if TASK=='004':
                ok,_=testing(d,'baseline')
                require(ok,'Go checks lỗi. Xem baseline.txt.')
                if op=='check' or not evidence:
                    img=build(d)
                    if op!='check':save('image',img)
            else:
                rc,out=offline(d,['go','test','-count=1','./...']);report('baseline',out)
                require(rc==0,'Baseline lỗi. Xem baseline.txt.')
        if op=='check':
            log('CHECK PASS. Không gọi PUBG.');return
        save('baseline',True)
    if TASK=='004':
        if not evidence:
            require(not report_only, 'Thiếu evidence. Không chạy live trong chế độ chỉ báo cáo.')
            save('phase','PILOT')
            require(get('discovery') or os.getenv('PUBG_API_KEY','').strip(),'Đặt PUBG_API_KEY trong .env hoặc shell rồi resume.')
            call('docker','info','--format','{{.ServerVersion}}')
            img=get('image')
            if sp.run(['docker','image','inspect',img],env=ENV,capture_output=True,timeout=config.docker_timeout_sec).returncode:
                with tempfile.TemporaryDirectory(dir=HOME) as tmp:
                    d=Path(tmp)/'baseline';clone(ROOT,d,current)
                    require(build(d)==img,'Image thay đổi. Kiểm tra lại Docker image gốc.')
            evidence=pilot(img,base)
        else:log('Dùng lại số liệu pilot. Không gọi PUBG.')
        audit = get('offline-audit')
        if audit:
            evidence = dict(evidence, offline_audit=audit)
    require(head(ROOT)==base and workspace_ready(),'Repo thay đổi trong quá trình kiểm tra.')
    if extend:
        k = f'r{config.max_rounds}'
        require(op == 'resume' and spark_profile() and not approved and
                ((get(k+'-lead') or '').endswith(('FIX','RETEST')) or
                 (get(k+'-review') or '').endswith('CODE_FIX')),
                'Chỉ thêm vòng sau khi vòng cuối yêu cầu sửa hoặc kiểm tra lại.')
        config = Settings(**{**asdict(config), 'max_rounds':config.max_rounds+1})
        save('settings',asdict(config))
        log('Đã thêm vòng Spark',config.max_rounds)
    save('phase','AGENTS')
    execute(imported['base'] if imported else base,pairs,evidence)
    save('phase','APPROVED')

def review_copy(target):
    """Create a private review checkout, without applying to the active workspace."""
    approved = get('approved')
    require(approved and python_profile(), 'Cần APPROVE và task Python.')
    impl, qa, checksum = approved
    require(not target.exists() and not target.is_relative_to(ROOT), 'Cần thư mục review mới bên ngoài repo.')
    require(head(ROOT)==get('base') and clean(ROOT), 'Baseline đã thay đổi.')
    for n in range(1,config.max_rounds+1):
        evidence = get(f'r{n}-qa')
        if evidence and evidence[1]==qa and evidence[2] and evidence[4].endswith('QA_PASS'):
            source=Path(evidence[0])
            ensure(source,qa)
            require(git(source,'rev-parse',qa+'^')==impl, 'Sai SHA implementation.')
            patch=git(source,'diff','--binary',get('base'),qa,raw=True)
            require(hashlib.sha256(patch).hexdigest()==checksum, 'Patch khác checkpoint.')
            clone(source,target,qa)
            git(target,'branch',f'qa/TASK-{TASK}-{PROFILE.package}',qa)
            git(target,'switch','-c',f'feat/TASK-{TASK}-{PROFILE.package}',impl)
            ensure(target,impl)
            log('APPROVED REVIEW',target,'base',get('base'),'implementation',impl,'QA',qa)
            return
    raise RuntimeError('Thiếu bằng chứng QA đúng SHA.')


def state_root():
    return Path.home()/'.local/state/wwdm'/hashlib.sha256(os.fsencode(ROOT)).hexdigest()[:12]


def board_rows(text):
    rows = {}
    for line in text.splitlines():
        if not re.match(r'^\| \[\d{3} ', line):
            continue
        cells = [x.strip() for x in line.split('|')[1:-1]]
        task = line[3:6]
        require(len(cells)==5 and task not in rows and f'(TASK-{task}.md)' in cells[0],
                'Dòng board không hợp lệ '+task)
        deps = re.findall(r'\b[0-9]{3}\b',cells[3])
        require(task in ('001','004') or re.fullmatch(r'\d{3}(?:,\s*\d{3})*', cells[3]),
                'Sai cột phụ thuộc '+task)
        rows[task] = (line, deps, cells[4])
    require(rows and all(d in rows and d!=n for n,(_,deps,_) in rows.items() for d in deps),
            'Board thiếu task hoặc phụ thuộc.')
    return rows


def checkpoint_phase(task):
    path = state_root()/task/'state.db'
    if not path.is_file():
        return '-'
    conn = sqlite3.connect(path.as_uri()+'?mode=ro',uri=True)
    try:
        row = conn.execute("SELECT val FROM state WHERE key='phase'").fetchone()
        return json.loads(row[0]) if row else '-'
    finally:
        conn.close()


def merged_tasks():
    result = {}
    for line in git(ROOT,'log','main','--topo-order','--format=%h %s').splitlines():
        subject = line.partition(' ')[2]
        match = re.match(r'(?:Merge .*?\b)?feat/TASK-(\d{3})\b',subject,re.I)
        if not match:
            match = re.match(r'feat\(TASK-(\d{3})\)!?:\s+',subject,re.I)
        if match:
            result.setdefault(match[1],line.split()[0])
    return result


def completed(rows):
    # The board explicitly preserves the pre-pilot PLANNED row for 004.
    return {'004'} | {n for n,(_,_,state) in rows.items() if state=='ACCEPTED'}


def show_board(sync=False, write=False, accept=()):
    path = PROFILE_DIR/'README.md'
    board = path.read_text()
    rows = board_rows(board)
    for n in accept:
        require(n in rows and n>'004', 'Không thể nghiệm thu TASK-'+n)
    done = completed(rows) | set(accept)
    merges = merged_tasks()
    changes = {}
    print('Task  Board       Checkpoint  Trên main   Đề xuất')
    for n,(line,deps,old) in rows.items():
        new = old
        if n in accept:
            new = 'ACCEPTED'
        elif n>'004' and old in ('PLANNED','READY') and n not in merges:
            new = 'READY' if set(deps)<=done else 'PLANNED'
        note = ''
        if n>'004':
            doc = specification(n)
            status = re.search(r'^P[0-9]+ · [^\n]+? · ([A-Z_]+) · ',doc,re.M)
            require(status, 'Thiếu trạng thái TASK-'+n)
            if status[1]!=new:
                changes[PROFILE_DIR/f'TASK-{n}.md'] = doc[:status.start(1)]+new+doc[status.end(1):]
                note = 'Markdown → '+new
            if old!=new:
                board = board.replace(line,line.rsplit('|',2)[0]+'| '+new+' |')
                note = '→ '+new
            if n in merges and n not in done:
                note = 'Có trên main, chờ xác nhận'
        print(f'{n}   {old:11} {checkpoint_phase(n):11} {merges.get(n,"-"):11} {note}')
    if '**Có thể giao**' in board:
        ready = [f'TASK-{n}' for n,(_,_,status) in board_rows(board).items() if status=='READY']
        board = re.sub(r'(?m)^\*\*Có thể giao\*\* .*$', '**Có thể giao** — ' +
                       (', '.join(ready) if ready else 'Chưa có task READY') + '.', board)
    if board != path.read_text():
        changes[path] = board
    if sync and write:
        require(all(not target.is_symlink() for target in changes), 'Không ghi qua symlink.')
        for target, content in changes.items():
            if b'\r\n' in target.read_bytes():
                content = content.replace('\n','\r\n')
            target.write_bytes(content.encode())
    if sync:
        print('Đã cập nhật' if write else 'Dự kiến cập nhật',len(changes),'file.')


def doctor(task):
    global TASK, PROFILE, HOME, config
    TASK = task
    PROFILE = load_profile(task)
    config = Settings.read({})
    tools = ['git','go','gofmt','unshare','claude','agy','codex']
    if task=='004' or python_profile():
        tools.append('docker')
    missing = [name for name in tools if not shutil.which(name)]
    require(not missing,'Thiếu '+', '.join(missing))
    print('CLI có trong PATH:', ', '.join(tools), '· Python',sys.version.split()[0],flush=True)
    with tempfile.TemporaryDirectory() as tmp:
        HOME = Path(tmp)
        runtime_checks()


def project_command():
    parser = argparse.ArgumentParser()
    parser.add_argument('operation',choices=['board','sync','doctor'])
    parser.add_argument('task',nargs='?',choices=task_ids())
    parser.add_argument('--write',action='store_true')
    parser.add_argument('--accept',action='append',default=[],metavar='NNN',
                        help='Chủ dự án xác nhận nghiệm thu trực tiếp. Thêm --write để ghi.')
    args=parser.parse_args()
    require(git(ROOT,'rev-parse','--show-toplevel')==str(ROOT),'Chạy từ root repo.')
    if args.operation!='sync' and (args.write or args.accept):
        parser.error('--write và --accept chỉ dùng cho sync')
    if args.operation=='doctor':
        return doctor(args.task or '002')
    if args.task:
        parser.error('Chỉ doctor nhận mã task.')
    if not args.write:
        return show_board(args.operation=='sync',False,args.accept)
    root = state_root()
    root.mkdir(parents=True,exist_ok=True)
    with (root/'lock').open('a') as guard:
        try:
            fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError('Một controller đang chạy trong repo.')
        show_board(True,True,args.accept)


def spec_hash(task):
    return hashlib.sha256(specification(task).encode()).hexdigest()


def main():
    global TASK,HOME,QA,db,PROFILE
    if len(sys.argv)>1 and sys.argv[1] in ('board','sync','doctor'):
        return project_command()
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('task',choices=task_ids())
    parser.add_argument('command',choices=['check','run','status','resume','apply','audit','live'])
    parser.add_argument('--tournament-id',help='005 live: chọn đúng một giải và trận đầu tiên')
    parser.add_argument('--report-only', action='store_true',
                        help='004 resume: chỉ chạy vòng báo cáo từ evidence và audit đã lưu')
    parser.add_argument('--extend-one',action='store_true',
                        help='Spark resume: thêm một vòng sau FIX hoặc RETEST ở vòng cuối')
    parser.add_argument('--review-copy',type=Path,help='Bản sao riêng sau APPROVE, chỉ cho Python run/resume.')
    args=parser.parse_args()
    if args.command == 'live':
        if args.task != '005' or not args.tournament_id:
            parser.error('Chỉ hỗ trợ 005 live --tournament-id ID')
    elif args.tournament_id is not None:
        parser.error('--tournament-id chỉ dùng với 005 live')
    if args.report_only and (args.task, args.command) != ('004', 'resume'):
        parser.error('--report-only chỉ dùng với 004 resume')
    if args.command == 'audit' and args.task != '004':
        parser.error('audit chỉ dùng với 004')
    TASK=args.task
    PROFILE=load_profile(TASK)
    if args.extend_one and (args.command!='resume' or not spark_profile()):
        parser.error('--extend-one chỉ dùng cho Spark resume')
    QA='reports/pilot.md' if TASK=='004' else f'tests/acceptance/task{TASK}_test.go'
    if args.review_copy and (args.command not in ('run','resume') or not python_profile()):
        parser.error('--review-copy chỉ hỗ trợ Python run/resume')
    if python_profile(): QA=f'tests/acceptance/test_task{TASK}.py'
    require(git(ROOT,'rev-parse','--show-toplevel')==str(ROOT),'Chạy từ root repo.')
    if args.command in ('check', 'run', 'resume', 'live') and not args.report_only:
        load_dotenv(ROOT / '.env')
    if args.command in ('check','run','resume'):
        rows = board_rows((PROFILE_DIR/'README.md').read_text())
        require(TASK in rows,'Task chưa đăng ký trên board.')
        missing = set(rows[TASK][1])-completed(rows)
        require(not missing,'Chưa nghiệm thu phụ thuộc '+', '.join(sorted(missing)))
        if args.command=='run' and TASK>'004':
            require(rows[TASK][2] in ('READY','IN_PROGRESS'), 'Kiểm tra trạng thái task trên board.')
    HOME=state_root()/TASK
    require(not HOME.is_relative_to(ROOT),'State phải ngoài repo.')
    HOME.mkdir(parents=True,exist_ok=True);log('State',HOME)
    with (HOME.parent/'lock').open('a') as guard:
        if args.command!='status':
            try:fcntl.flock(guard,fcntl.LOCK_EX|fcntl.LOCK_NB)
            except BlockingIOError: raise RuntimeError('Một controller đang chạy trong repo.')
        if args.command == 'live':
            tournament_live(args.tournament_id)
            return
        db=sqlite3.connect(HOME/'state.db',check_same_thread=False)
        db.execute('CREATE TABLE IF NOT EXISTS state(key TEXT PRIMARY KEY,val TEXT)')
        try:
            if args.command in ('run','resume'):save('error',None)
            dispatch(args.command, args.report_only, args.extend_one)
            if args.review_copy:review_copy(args.review_copy.resolve())
        except (Exception,KeyboardInterrupt) as e:
            if args.command in ('run','resume'):save('error',safe_error(e))
            raise
        finally:db.close()

def safe_error(e):
    if isinstance(e,KeyboardInterrupt):return 'Đã ngắt.'
    if isinstance(e,(RuntimeError,sp.CalledProcessError,FileNotFoundError,sp.TimeoutExpired)):
        secret=os.getenv('PUBG_API_KEY')
        return str(e).replace(secret,'***') if secret else str(e)
    return type(e).__name__+' · kiểm tra định dạng dữ liệu, CLI hoặc state.'

if __name__=='__main__':
    try:main()
    except (Exception,KeyboardInterrupt) as exc:
        print('Dừng:',safe_error(exc),file=sys.stderr);sys.exit(1)
