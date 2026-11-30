"""Real Wikimedia SSE -> durable JSONL spool (atomic rename, at-least-once)."""
import argparse
import json
import os
import time
import uuid
from pathlib import Path

import requests
from common import ROOT, WIKI_URL, USER_AGENT, atomic_json, event_id, wanted_event, init_dirs, utcnow


def sse_messages(lines):
    event, cursor, data = 'message', None, []
    for line in lines:
        if isinstance(line, bytes):
            line = line.decode('utf-8')
        if line == '':
            if data:
                yield event, cursor, '\n'.join(data)
            event, cursor, data = 'message', None, []
        elif line.startswith(':'):
            continue
        else:
            field, _, val = line.partition(':')
            val = val[1:] if val.startswith(' ') else val
            if field == 'data': data.append(val)
            elif field == 'id': cursor = val
            elif field == 'event': event = val


def envelope(event, mode):
    # Public event metadata may include usernames/IPs and free-text comments.
    # Drop those before writing; no personal editor tracking is needed.
    clean = {k: v for k, v in event.items() if k not in ('user', 'comment', 'parsedcomment')}
    return {'event_id':event_id(event), 'received_at':utcnow(), 'mode':mode, 'payload':clean}


def flush(rows):
    if not rows: return
    base = ROOT/'incoming'/'events'
    name = f'{time.time_ns()}-{uuid.uuid4().hex}.jsonl'
    # Hidden temp file ignored by Spark's file source. Rename only after close + fsync.
    tmp = base/('.'+name+'.tmp')
    with tmp.open('w', encoding='utf-8') as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False)+'\n')
        f.flush(); os.fsync(f.fileno())
    os.replace(tmp, base/name)


def real(seconds):
    state_path = ROOT/'state'/'producer.json'
    state = json.loads(state_path.read_text()) if state_path.exists() else {}
    cursor = state.get('cursor')
    total = int(state.get('captured',0))
    deadline = time.monotonic()+seconds if seconds else float('inf')
    while time.monotonic() < deadline:
        batch=[]; last=cursor; last_flush=time.monotonic()
        try:
            headers={'User-Agent':USER_AGENT,'Accept':'text/event-stream'}
            if cursor: headers['Last-Event-ID']=cursor
            with requests.get(WIKI_URL, headers=headers, stream=True, timeout=(15,45)) as response:
                response.raise_for_status()
                print('Connected to Wikimedia SSE')
                for kind, eid, data in sse_messages(response.iter_lines(chunk_size=1024)):
                    if eid: last=eid
                    if kind=='message':
                        try: event=json.loads(data)
                        except ValueError: event={}
                        if isinstance(event,dict) and wanted_event(event):
                            batch.append(envelope(event,'real'))
                    now=time.monotonic()
                    if now-last_flush >= 5 or len(batch)>=100 or now>=deadline:
                        flush(batch); total+=len(batch); batch=[]
                        cursor=last
                        atomic_json(state_path, {'cursor':cursor,'captured':total,'status':'connected','updated_at':utcnow(),'mode':'real'})
                        last_flush=now
                    if now>=deadline: break
        except (requests.RequestException, UnicodeError) as e:
            print(f'SSE interrupted: {type(e).__name__}: {e}; retrying after 5s')
            flush(batch); total+=len(batch); cursor=last
            atomic_json(state_path, {'cursor':cursor,'captured':total,'status':'reconnecting','updated_at':utcnow(),'mode':'real'})
            time.sleep(5)
            continue
        flush(batch); total+=len(batch); cursor=last
        atomic_json(state_path, {'cursor':cursor,'captured':total,'status':'stopped' if time.monotonic()>=deadline else 'reconnecting','updated_at':utcnow(),'mode':'real'})
        if time.monotonic()<deadline: time.sleep(2)
    print(f'Captured total: {total}')


def demo(count):
    rows=[]
    for i in range(count):
        # Repeat stable IDs on every replay, deliberately exercising Silver deduplication.
        rows.append(envelope({'id':f'demo-{i}', 'wiki':'enwiktionary','namespace':0,'type':'new' if i%4==0 else 'edit','title':['otter','fox','owl','moon','apple'][i%5], 'timestamp':int(time.time())-i*60,'bot':i%3==0,'length':{'old':100,'new':100+i},'revision':{'old':i,'new':i+1}},'demo'))
    flush(rows)
    atomic_json(ROOT/'state'/'producer.json', {'mode':'demo','captured':count,'status':'demo replay','updated_at':utcnow()})
    print(f'Wrote {count} SYNTHETIC events; not live data.')


def main():
    p=argparse.ArgumentParser(); p.add_argument('--seconds',type=int,default=0);p.add_argument('--demo',action='store_true');p.add_argument('--count',type=int,default=12)
    a=p.parse_args(); init_dirs()
    manifest=ROOT/'raw'/'manifest.json'
    if not manifest.exists(): raise SystemExit('Run download.py first.')
    mode=json.loads(manifest.read_text())['mode']
    if a.demo != (mode=='demo'): raise SystemExit('Mode mismatch: demo fixture and real events must not be mixed.')
    if a.demo: demo(a.count)
    else: real(a.seconds)

if __name__=='__main__': main()
