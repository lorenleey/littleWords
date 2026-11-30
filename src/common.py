"""Shared filesystem conventions and small, pure helpers."""
import hashlib
import json
import os
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(os.getenv('LITTLE_WORDS_DATA', '/data'))
WIKI_URL = 'https://stream.wikimedia.org/v2/stream/recentchange'
KAikki_URL = 'https://kaikki.org/dictionary/English/kaikki.org-dictionary-English.jsonl'
WORDHOARD_URL = 'https://github.com/natema/wordhoard/releases/download/v0.1.0/wordhoard-csv-v0.1.0.zip'
USER_AGENT = os.getenv('WIKI_USER_AGENT', 'LittleWords/1.0 (academic demo; https://github.com/lorenleey)')

def utcnow():
    return datetime.now(timezone.utc).isoformat()

def atomic_json(path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + '.tmp')
    tmp.write_text(json.dumps(obj, ensure_ascii=False, indent=2), encoding='utf-8')
    os.replace(tmp, path)

def normalize(value):
    return unicodedata.normalize('NFC', value).strip() if isinstance(value, str) else None

def event_id(event):
    if event.get('id') is not None:
        return f"{event.get('wiki')}:{event['id']}"
    if isinstance(event.get('meta'), dict) and event['meta'].get('id'):
        return str(event['meta']['id'])
    return hashlib.sha256(json.dumps(event, sort_keys=True).encode()).hexdigest()

def wanted_event(event):
    return (event.get('wiki') == 'enwiktionary' and event.get('namespace') == 0
            and event.get('type') in ('edit', 'new'))

def init_dirs():
    for name in ('raw', 'incoming/events', 'state', 'bronze', 'silver', 'gold', 'serving', 'reports', 'imports'):
        (ROOT / name).mkdir(parents=True, exist_ok=True)
