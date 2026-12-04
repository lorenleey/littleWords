"""Publish bounded, read-only serving snapshots derived from Gold (not independent data)."""
import json
import os
import sqlite3
from datetime import timezone
from pyspark.sql import functions as F
from common import ROOT, atomic_json, utcnow


def report(name):
    p=ROOT/'reports'/f'{name}.json'
    return json.loads(p.read_text()) if p.exists() else {}


def publish_dictionary(spark,limit):
    from pipeline import read, require, manifest
    require(spark,'gold/lexicon','gold/pos_stats','gold/frequency_bands','gold/game_words')
    dest=ROOT/'serving'/'lexicon.sqlite'; tmp=dest.with_suffix('.tmp')
    if tmp.exists(): tmp.unlink()
    con=sqlite3.connect(tmp)
    try:
        con.executescript('''CREATE TABLE lexicon(word TEXT NOT NULL, pos TEXT NOT NULL, upos TEXT NOT NULL, lemma_key TEXT NOT NULL, sense_count INTEGER, definitions TEXT, topics TEXT, rank INTEGER, corpus_count INTEGER, cefr TEXT, PRIMARY KEY(word,pos));
CREATE INDEX lexicon_lemma_idx ON lexicon(lemma_key);
CREATE INDEX lexicon_rank_idx ON lexicon(rank);
CREATE TABLE game_words(word TEXT, theme TEXT, rank INTEGER, PRIMARY KEY(word,theme));
CREATE INDEX theme_idx ON game_words(theme,rank);
CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);''')
        lex=read(spark,'gold/lexicon')
        rows=lex.orderBy(F.col('rank').asc_nulls_last(),'word','pos').limit(limit)
        def row_values():
            for r in rows.toLocalIterator():
                yield (r.word,r.pos,r.upos,r.lemma_key,r.sense_count,json.dumps(r.definitions,ensure_ascii=False),json.dumps(r.topics,ensure_ascii=False),r.rank,r.corpus_count,r.cefr)
        con.executemany('INSERT INTO lexicon VALUES (?,?,?,?,?,?,?,?,?,?)',row_values())
        # Publish up to 1,000 candidates per theme; may include words not in bounded explorer.
        from pyspark.sql import Window
        games=read(spark,'gold/game_words').withColumn('_rn',F.row_number().over(Window.partitionBy('theme').orderBy(F.col('rank').asc_nulls_last(),'word'))).filter('_rn<=1000')
        con.executemany('INSERT INTO game_words VALUES (?,?,?)',((r.word,r.theme,r.rank) for r in games.toLocalIterator()))
        count=con.execute('SELECT COUNT(*) FROM lexicon').fetchone()[0]
        payload={'mode':manifest()['mode'],'updated_at':utcnow(),'exported_entries':count,'export_limit':limit,'gold':report('gold'),'bronze':report('bronze'),'silver':report('silver'),'pos':[r.asDict() for r in read(spark,'gold/pos_stats').orderBy(F.desc('entries'),'upos').collect()],'frequency_bands':[r.asDict() for r in read(spark,'gold/frequency_bands').collect()],'cefr_distribution':[r.asDict() for r in read(spark,'gold/vocabulary_analytics').groupBy('cefr_group').agg(F.sum('entries').alias('entries')).orderBy('cefr_group').collect()],'source_manifest':manifest()}
        con.execute('INSERT INTO metadata VALUES (?,?)',('summary',json.dumps(payload,ensure_ascii=False)))
        con.commit()
    finally: con.close()
    os.replace(tmp,dest)
    print(f'Published {count:,} lexicon entries to {dest}')


def publish_activity(spark):
    from pipeline import read, exists, manifest
    payload={'mode':manifest()['mode'],'updated_at':utcnow(),'windows':[],'top_pages':[],'latest':[],'metrics':report('live')}
    def row(r):
        d=r.asDict()
        for k,v in list(d.items()):
            if hasattr(v,'isoformat'): d[k]=v.replace(tzinfo=timezone.utc).isoformat()
        return d
    if exists(spark,'gold/activity'):
        payload['windows']=[row(r) for r in read(spark,'gold/activity').orderBy(F.desc('window_start')).limit(60).collect()][::-1]
        payload['top_pages']=[r.asDict() for r in read(spark,'gold/edited_pages').orderBy(F.desc('count'),'title').limit(10).collect()]
        payload['latest']=[row(r) for r in read(spark,'silver/events').select('title','event_type','event_at','bot','revision_id').orderBy(F.desc('event_at'),'title').limit(20).collect()]
    atomic_json(ROOT/'serving'/'activity.json',payload)
