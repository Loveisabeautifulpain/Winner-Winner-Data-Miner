#!/usr/bin/env python3
"""WSL: python3 ~/wwdm004.py prepare | check | run --live
prepare applies the approved local TASK-003 patch if needed and checks Docker.
check repeats preflight without applying. Only run --live contacts PUBG.
No staging, committing, branch changes, push or merge. Local reports only.
"""
from pathlib import Path
import hashlib, json, os, sqlite3, subprocess as sp, sys, tempfile, shutil, time, random, statistics, math, re
from collections import Counter
from datetime import datetime,timezone
R=Path.cwd().resolve()
S=Path.home()/'.local/state/wwdm003_local'/hashlib.sha256(os.fsencode(R)).hexdigest()[:12]
ENV={k:v for k,v in os.environ.items() if not k.startswith(('PUBG_','WWDM_'))}
os.umask(0o077)
def need(ok,msg):
    if not ok: raise RuntimeError(msg)
def call(*cmd,cap=False,env=ENV,cwd=R):
    p=sp.run(cmd,env=env,cwd=cwd,check=True,stdout=sp.PIPE if cap else None)
    return p.stdout.decode().strip() if cap else None
def git(*a):return call('git',*a,cap=True)
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def read(p):return json.loads(p.read_bytes())
def rows(p):return [json.loads(line) for line in p.read_bytes().splitlines() if line.strip()]
def apply3():
    patch=S/'TASK-003.patch'
    if not patch.is_file():
        need((R/'tests/acceptance/task003_test.go').is_file(),'Không tìm thấy patch TASK-003 hay test đã apply.')
        print('Có test TASK-003, thiếu patch để đối chiếu. Chỉ chạy kiểm tra.')
        return
    with sqlite3.connect((S/'state.db').as_uri()+'?mode=ro',uri=True) as db:
        state={k:json.loads(v) for k,v in db.execute("SELECT key,val FROM state WHERE key IN ('approved','base','replay-proof')")}
    dev,qa,h=state['approved']
    need(digest(patch)==h and state['replay-proof'][0]==qa and state['replay-proof'][1]>0,'Patch hoặc replay không khớp.')
    def applied():
        return sp.run(['git','apply','--reverse','--check',str(patch)],stderr=sp.DEVNULL,env=ENV).returncode==0
    if applied():print('TASK-003 đã apply.');return
    need(git('rev-parse','HEAD')==state['base'] and git('branch','--show-current')=='feat/task-003','Sai base hoặc branch. Không sửa file. Nếu đã tích hợp code, dùng check.')
    call(sys.executable,'tools/wwdm003_local.py','apply')
    need(applied(),'Chưa xác nhận được patch sau apply.')
def container(img,root,args,network=False,key=False):
    cmd=['docker','run','--rm','--user',f'{os.getuid()}:{os.getgid()}','-v',f'{root}:/data']
    if not network:cmd+=['--network','none']
    env=ENV.copy()
    if key:
        env['PUBG_API_KEY']=os.environ['PUBG_API_KEY']
        cmd+=['-e','PUBG_API_KEY']
    return sp.run([*cmd,img,*args,'--data-dir','/data'],env=env,stdout=sp.DEVNULL,stderr=sp.DEVNULL,timeout=3600).returncode
def check():
    for x in ['tests/acceptance/task003_test.go','cmd/collector/replay_test.go','tasks/TASK-004.md','services/collector.md']:
        need((R/x).is_file(),'Thiếu '+x)
    print('Go tests, race, vet',flush=True)
    for cmd in [('test','-count=1'),('test','-race','-count=1'),('vet',)]:call('go',*cmd,'./...')
    call('docker','info','--format','{{.ServerVersion}}')
    df=next((x for x in ['Dockerfile','services/collector/Dockerfile'] if (R/x).is_file()),None)
    need(df,'Chưa tìm thấy Dockerfile collector.')
    with tempfile.TemporaryDirectory() as tmp:
        ctx=Path(tmp)/'build';ctx.mkdir()
        files=[R/df,R/'go.mod',R/'go.sum',R/'.dockerignore']
        for folder in ('cmd','internal','tests','pkg'):
            files+=list((R/folder).rglob('*.go'))
        for p in files:
            if not p.is_file():continue
            need(p.resolve()==p,'Không dùng symlink trong build context.')
            dest=ctx/p.relative_to(R);dest.parent.mkdir(parents=True,exist_ok=True);shutil.copyfile(p,dest)
        iid=Path(tmp)/'image'
        call('docker','build','--iidfile',str(iid),'-f',df,'.',cwd=ctx)
        img=iid.read_text().strip()
        data=Path(tmp)/'data';data.mkdir()
        (data/'ids.txt').write_text('m1\nm1\nm2\n')
        rc=container(img,data,['discover','--ids','/data/ids.txt','--shard','steam','--run-id','smoke'])
        need(rc==0,'Docker discover thất bại. Kiểm tra ENTRYPOINT, mount và UID trong services/collector.md.')
        need([x['match_id'] for x in rows(data/'runs/smoke/ids.jsonl')]==['m1','m2'],'Snapshot smoke sai.')
    print('PASS Go + Docker discover offline. Chưa gọi PUBG.')
    return img
def verify(root,mid):
    bronze=root/'bronze'
    def file(sub):return bronze/sub/'steam'/(mid+'.json')
    m=read(file('manifests'))
    need(m['status']=='complete' and m['match_id']==mid and m['shard']=='steam','Manifest sai.')
    paths=[file('matches'),file('telemetry')]
    for p,k in zip(paths,['match','telemetry']):
        need(p.stat().st_size==m[k+'_bytes'] and digest(p)==m[k+'_sha256'],'Checksum hoặc kích thước sai.')
    obj=read(paths[0])['data'];events=read(paths[1])
    need(obj['id']==mid and isinstance(events,list) and events and any(isinstance(e,dict) and e.get('_T') and e.get('_D') for e in events),'Schema sai.')
    squad=obj['attributes'].get('gameMode','').startswith('squad')
    def hit(e):
        if not isinstance(e,dict) or e.get('_T')!='LogPlayerTakeDamage' or not e.get('_D'):return False
        a=e.get('attacker') or {};v=e.get('victim') or {};loc=v.get('location') or {}
        return all(type(x) in (int,float) for x in (a.get('teamId'),v.get('teamId'),loc.get('x'),loc.get('y'),e.get('damage'))) and a['teamId']!=v['teamId'] and e['damage']>0
    return sum(p.stat().st_size for p in paths),len(events),squad,squad and any(map(hit,events)),m['match_sha256'],m['telemetry_sha256']
def live(img):
    utc=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')
    root=Path.home()/'wwdm-collection'/'pilot-004'/utc
    root.mkdir(parents=True,exist_ok=False)
    print('Pilot:',root,flush=True)
    seed=4;start=time.monotonic();good={};bad=Counter();tested=0;available=0;rerun=0;decision='BLOCKED';attempts=0
    try:
        need(container(img,root,['discover','--live','--shard','steam','--run-id','discover'],True,True)==0,'Live discover lỗi. Kiểm tra key, mạng và CLI.')
        items={}
        for row in rows(root/'runs/discover/ids.jsonl'):
            mid=row['match_id']
            need(row['shard']=='steam' and re.fullmatch('[A-Za-z0-9_-]+',mid),'ID/shard không hợp lệ.')
            items[mid]=row
        ids=sorted(items);available=len(ids);random.Random(seed).shuffle(ids)
        def collect(batch,name,net):
            snap=root/(name+'.jsonl')
            snap.write_text(''.join(json.dumps(items[x])+'\n' for x in batch))
            rc=container(img,root,['collect','--snapshot','/data/'+snap.name,'--run-id',name,'--workers','2'],net)
            folder=root/'runs'/name
            need(rc in (0,1) and (folder/'summary.json').is_file(),'Collect lỗi hoặc thiếu summary.')
            summary=read(folder/'summary.json');result=rows(folder/'results.jsonl')
            need(len(result)==len(batch) and {x['match_id'] for x in result}==set(batch),'Sai tập kết quả.')
            counts=Counter(x['outcome'] for x in result)
            need(all(summary[k]==counts[k] for k in ('complete','skipped','failed','pending')) and summary['unique_ids']==len(batch) and summary['attempted']==counts['complete']+counts['failed'] and (rc==0)==(counts['failed']+counts['pending']==0),'Summary hoặc exit code sai.')
            return result
        while len(good)<100 and tested<min(available,150):
            n=1 if not tested else 10 if tested==1 else 100-len(good)
            batch=ids[tested:min(tested+n,150)]
            tested+=len(batch)
            for row in collect(batch,'cold-'+str(tested),True):
                mid=row['match_id']
                if row['outcome']=='complete':good[mid]=verify(root,mid)
                else:
                    stage=row.get('stage')
                    bad[stage if stage in ('match','telemetry','manifest','storage','validate','download','write') else 'other']+=1
            print('Verified',len(good),'/',tested,flush=True)
            need(good,'Smoke 1 trận chưa đạt. Dừng trước batch tiếp theo.')
        need(good,'Không có cặp hợp lệ.')
        cold=time.monotonic()-start
        for row in collect(list(good),'rerun',False):
            mid=row['match_id']
            need(row['outcome']=='skipped' and verify(root,mid)==good[mid],'Rerun hoặc checksum sai.')
            need(row.get('attempts')==0,'Không xác nhận được attempts=0.')
            rerun+=1
        decision='GO' if len(good)==100 and any(x[3] for x in good.values()) else 'REDUCE_SCOPE'
    finally:
        sizes=sorted(x[0] for x in good.values())
        stats={'UTC':utc,'shard':'steam','seed':seed,'HEAD':git('rev-parse','HEAD'),'working_tree_dirty':bool(git('status','--porcelain')),'image':img,'workers':2,'available':available,'selected':tested,'verified':len(good),'errors_by_stage':dict(bad),'events':sum(x[1] for x in good.values()),'squad':sum(x[2] for x in good.values()),'squad_with_located_enemy_hit':sum(x[3] for x in good.values()),'verified_skipped_no_network':rerun,'wall_seconds':round(time.monotonic()-start,2)}
        if sizes:stats.update(pair_bytes_p50=statistics.median(sizes),pair_bytes_p95=sizes[math.ceil(.95*len(sizes))-1],estimated_bytes_10000_pairs=round(statistics.mean(sizes)*10000))
        if 'cold' in locals():stats['verified_pairs_per_minute']=round(len(good)*60/cold,2)
        report=root/'reports/pilot.md';report.parent.mkdir(exist_ok=True)
        report.write_text('# TASK-004 · '+decision+' (provisional)\n\n'+'\n'.join(f'- {k} = {v}' for k,v in stats.items())+'\n\nRerun only covers verified pairs. Network disabled, attempts checked. HTTP GET, RPM and retry counts are not independently instrumented. Squad hit coverage is a proxy. Independent QA pending.\n')
        print(decision,report)
def main():
    args=sys.argv[1:]
    need(args in (['prepare'],['check'],['run','--live']),__doc__)
    need(git('rev-parse','--show-toplevel')==str(R),'Chạy ở root repo.')
    if args==['prepare']:apply3()
    if args==['run','--live']:need(os.environ.get('PUBG_API_KEY','').strip(),'Thiếu PUBG_API_KEY trong môi trường WSL.')
    img=check()
    if args==['run','--live']:live(img)
if __name__=='__main__':
    try:main()
    except Exception as e:
        print('Dừng:',type(e).__name__,str(e) if isinstance(e,(RuntimeError,sp.CalledProcessError,FileNotFoundError)) else 'Kiểm tra CLI và data contract.',file=sys.stderr);sys.exit(1)
