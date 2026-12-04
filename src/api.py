"""FastAPI serving layer. No writes or SQL supplied by users."""
import json
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from fastapi import FastAPI, HTTPException, Query
from fastapi.staticfiles import StaticFiles
from fastapi.responses import FileResponse
from common import ROOT, normalize
from puzzle import make_puzzle

app=FastAPI(title='Little Words',version='1.0.0')
WEB=Path(__file__).resolve().parents[1]/'web'

@contextmanager
def db():
    p=ROOT/'serving'/'lexicon.sqlite'
    if not p.exists(): raise HTTPException(503,'Gold snapshot not published. Run phase 5.')
    con=sqlite3.connect(p.as_uri()+'?mode=ro',uri=True)
    con.row_factory=sqlite3.Row
    try: yield con
    finally: con.close()


def read_json(path, fallback):
    try: return json.loads(path.read_text(encoding='utf-8'))
    except (FileNotFoundError,json.JSONDecodeError): return fallback

@app.get('/api/health')
def health(): return {'status':'ok','dictionary_ready':(ROOT/'serving'/'lexicon.sqlite').exists()}

@app.get('/api/summary')
def summary():
    with db() as con: return json.loads(con.execute("SELECT value FROM metadata WHERE key='summary'").fetchone()[0])

@app.get('/api/words')
def words(q:str=Query('',max_length=80),pos:str=Query('',max_length=20),limit:int=Query(30,ge=1,le=100),offset:int=Query(0,ge=0,le=50000)):
    exact=(normalize(q) or '').lower()
    q=exact.replace('\\','\\\\').replace('%','\\%').replace('_','\\_')
    with db() as con:
        rows=con.execute("""SELECT * FROM lexicon WHERE lemma_key LIKE ? ESCAPE '\\' AND (?='' OR upos=?) ORDER BY CASE WHEN lemma_key=? THEN 0 ELSE 1 END, rank IS NULL,rank,word,pos LIMIT ? OFFSET ?""",(q+'%',pos,pos,exact,limit,offset)).fetchall()
    return {'results':[{**dict(r),'definitions':json.loads(r['definitions']),'topics':json.loads(r['topics'])} for r in rows],'limit':limit,'offset':offset}

@app.get('/api/activity')
def activity():
    result=read_json(ROOT/'serving'/'activity.json',{'windows':[],'top_pages':[],'latest':[],'metrics':{}})
    producer=read_json(ROOT/'state'/'producer.json',{})
    # Cursor is infrastructure metadata; omit from public UI.
    result['producer']={k:v for k,v in producer.items() if k!='cursor'}
    result['orchestrator']=read_json(ROOT/'state'/'orchestrator.json',{})
    return result

@app.get('/api/puzzle')
def puzzle(theme:str=Query('Animals',max_length=20)):
    if theme not in ('Animals','Food','Space','Mixed'): raise HTTPException(400,'Unknown theme')
    with db() as con:
        rows=con.execute('SELECT word FROM game_words WHERE theme=? ORDER BY rank IS NULL,rank,word LIMIT 100',(theme,)).fetchall()
        if len(rows)<3:
            rows=con.execute('SELECT DISTINCT word FROM game_words ORDER BY word LIMIT 100').fetchall()
            theme='Mixed (fallback)'
    result=make_puzzle([r['word'] for r in rows]);result['theme']=theme
    if len(result['words'])<3: raise HTTPException(404,'Not enough suitable words. Ingest a larger sample.')
    return result

@app.get('/')
def index(): return FileResponse(WEB/'index.html')

app.mount('/assets',StaticFiles(directory=WEB),name='assets')
