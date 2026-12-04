import csv
import json
import os
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

BASE=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(BASE/'src'))
import common, download, producer, puzzle, api

class CoreTests(unittest.TestCase):
    def test_unicode(self):
        self.assertEqual(common.normalize('  cafe\u0301 '),'café')
        self.assertNotEqual(common.normalize('May'),common.normalize('may'))

    def test_sse(self):
        self.assertEqual(list(producer.sse_messages([': heartbeat','id: 42','event: message','data: {"a":','data: 1}',''])),[('message','42','{"a":\n1}')])
        self.assertTrue(common.wanted_event({'wiki':'enwiktionary','namespace':0,'type':'edit'}))
        self.assertFalse(common.wanted_event({'wiki':'enwiktionary','namespace':1,'type':'edit'}))
        self.assertFalse(common.wanted_event({'wiki':'enwiki','namespace':0,'type':'edit'}))
        row=producer.envelope({'id':1,'wiki':'enwiktionary','user':'sensitive','comment':'text'},'real')
        self.assertEqual(row['event_id'],'enwiktionary:1');self.assertNotIn('user',row['payload']);self.assertNotIn('comment',row['payload'])

    def test_local_download_and_dirty_data(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td); d=root/'d';d.mkdir()
            result=download.dictionary(str(BASE/'fixtures'/'dictionary.jsonl'),d,0)
            self.assertEqual(result['records'],40)
            self.assertEqual(len(list(d.glob('*.jsonl'))),1)
            self.assertIn('broken JSON',next(d.glob('*.jsonl')).read_text())
            f=download.frequency(str(BASE/'fixtures'/'frequency.csv'),root/'frequency.csv')
            self.assertEqual(f['records'],34)

    def test_spool_atomic(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);(root/'incoming/events').mkdir(parents=True)
            with patch.object(producer,'ROOT',root): producer.flush([{'a':1},{'a':2}])
            files=list((root/'incoming/events').iterdir());self.assertEqual(len(files),1);self.assertTrue(files[0].name.endswith('.jsonl'));self.assertEqual([json.loads(x) for x in files[0].read_text().splitlines()],[{'a':1},{'a':2}])

    def test_puzzle(self):
        p=puzzle.make_puzzle(['otter','fox','owl','rabbit','seal','panda','moth','frog','whale','not valid'],seed=7)
        self.assertEqual(len(p['words']),8)
        for row in p['placements']:
            self.assertEqual(''.join(p['grid'][r][c] for r,c in row['cells']),row['word'])
        self.assertTrue(all(len(row)==p['size'] for row in p['grid']))

    def test_api_queries(self):
        with tempfile.TemporaryDirectory() as td:
            root=Path(td);(root/'serving').mkdir();p=root/'serving/lexicon.sqlite';con=sqlite3.connect(p)
            con.executescript('CREATE TABLE lexicon(word,pos,upos,lemma_key,sense_count,definitions,topics,rank,corpus_count,cefr);CREATE TABLE metadata(key,value);CREATE TABLE game_words(word,theme,rank);')
            con.execute('INSERT INTO lexicon VALUES(?,?,?,?,?,?,?,?,?,?)',('otter','noun','NOUN','otter',1,'["A mammal"]','[]',20,100,'A2'))
            con.execute('INSERT INTO metadata VALUES(?,?)',('summary','{"mode":"demo"}'))
            con.executemany('INSERT INTO game_words VALUES(?,?,?)',[('otter','Animals',20),('owl','Animals',30),('fox','Animals',40)])
            con.commit();con.close()
            with patch.object(api,'ROOT',root):
                self.assertEqual(api.summary()['mode'],'demo')
                self.assertEqual(api.words(q='ott',pos='',limit=30,offset=0)['results'][0]['word'],'otter')
                self.assertEqual(api.words(q='%',pos='',limit=30,offset=0)['results'],[])
                self.assertEqual(api.words(q="' OR 1=1 --",pos='',limit=30,offset=0)['results'],[])
                self.assertEqual(len(api.puzzle(theme='Animals')['words']),3)
                self.assertTrue(api.health()['dictionary_ready'])

if __name__=='__main__': unittest.main()
