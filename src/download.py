"""Historical inputs. Stream input line by line; no multi-GB pandas allocation."""
import argparse
import csv
import gzip
import hashlib
import io
import json
import os
import shutil
import tempfile
import zipfile
from contextlib import contextmanager
from pathlib import Path

import requests
from common import ROOT, KAikki_URL, WORDHOARD_URL, USER_AGENT, atomic_json, init_dirs, utcnow

@contextmanager
def open_input(source):
    """Local JSONL / gzip or HTTPS input; requests streaming avoids full download."""
    if source.startswith('https://'):
        with requests.get(source, stream=True, timeout=(15, 120), headers={'User-Agent': USER_AGENT}) as response:
            response.raise_for_status()
            response.raw.decode_content = True
            if source.endswith('.gz'):
                with gzip.GzipFile(fileobj=response.raw) as stream:
                    yield stream
            else:
                yield response.raw
    else:
        opener = gzip.open if source.endswith('.gz') else open
        with opener(source, 'rb') as stream:
            yield stream

def dictionary(source, destination, limit, english_only=False):
    count = 0
    scanned = 0
    digest = hashlib.sha256()
    output = None
    try:
        with open_input(source) as stream:
            for line in stream:
                if not line.strip():
                    continue
                scanned += 1
                # Use only for multilingual raw dump. Preserve all dirty rows for the English-only source.
                if english_only:
                    try:
                        if json.loads(line).get('lang_code') != 'en':
                            continue
                    except (ValueError, AttributeError):
                        continue
                if count % 5000 == 0:
                    if output:
                        output.close()
                    output = (destination / f'part-{count//5000:06d}.jsonl').open('wb')
                line = line.rstrip(b'\r\n') + b'\n'
                output.write(line)
                digest.update(line)
                count += 1
                if count % 50000 == 0:
                    print(f'Dictionary: {count:,} retained / {scanned:,} scanned')
                if limit and count >= limit:
                    break
    finally:
        if output:
            output.close()
    if not count:
        raise RuntimeError('No dictionary records received. Check input URL/file.')
    return {'source': source, 'records': count, 'scanned': scanned, 'sha256': digest.hexdigest(), 'limit': limit, 'english_prefilter': english_only}

def frequency(source, dest):
    """Extract the English CSV from Wordhoard release; accept local CSV as fallback."""
    with tempfile.TemporaryDirectory() as td:
        tmp = Path(td) / 'frequency'
        with open_input(source) as f, tmp.open('wb') as out:
            shutil.copyfileobj(f, out)
        if zipfile.is_zipfile(tmp):
            with zipfile.ZipFile(tmp) as z:
                candidates = [n for n in z.namelist() if n.lower().endswith('.csv')]
                english = [n for n in candidates if Path(n).stem.lower() in ('en','english','wordhoard-en','wordhoard_en') or Path(n).stem.lower().endswith(('-en','_en','-english','_english'))]
                # Inspect headers + first record, rather than assuming archive paths.
                if not english:
                    for n in candidates:
                        with z.open(n) as f:
                            reader = csv.DictReader(io.TextIOWrapper(f, encoding='utf-8-sig'))
                            row = next(reader, {})
                            if row.get('lang') == 'en':
                                english.append(n)
                if len(english) != 1:
                    raise RuntimeError(f'Cannot identify one English CSV: {candidates}. Extract English CSV manually and use --frequency.')
                with z.open(english[0]) as f, dest.open('wb') as out:
                    shutil.copyfileobj(f, out)
        else:
            shutil.copyfile(tmp, dest)
    with dest.open(encoding='utf-8-sig', newline='') as f:
        reader = csv.DictReader(f)
        required = {'lemma','pos','frequency_rank','frequency_count'}
        if not required.issubset(reader.fieldnames or []):
            raise RuntimeError(f'Unexpected frequency headers: {reader.fieldnames}; expected {required}')
        count = sum(1 for _ in reader)
    if not count:
        raise RuntimeError('Empty frequency file')
    return {'source':source, 'records':count, 'sha256':hashlib.sha256(dest.read_bytes()).hexdigest()}

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--mode', choices=['demo','real'], default='real')
    p.add_argument('--limit', type=int, default=50000, help='0 = all available records')
    p.add_argument('--dictionary', default=KAikki_URL)
    p.add_argument('--frequency', default=WORDHOARD_URL)
    p.add_argument('--english-only', action='store_true', help='For multilingual raw Wiktextract input')
    args = p.parse_args()
    if args.limit < 0:
        p.error('--limit must be non-negative')
    init_dirs()
    # Demo and real never share state: require an explicit reset before changing mode.
    manifest = ROOT/'raw'/'manifest.json'
    if manifest.exists():
        raise SystemExit('Historical input already exists. Reuse it or follow the documented reset procedure; no silent overwrite.')
    if args.mode == 'demo':
        args.dictionary = '/app/fixtures/dictionary.jsonl'
        args.frequency = '/app/fixtures/frequency.csv'
    with tempfile.TemporaryDirectory(dir=ROOT, prefix='download-') as td:
        stage = Path(td)/'raw'; stage.mkdir(); (stage/'dictionary').mkdir()
        d = dictionary(args.dictionary, stage/'dictionary', args.limit, args.english_only)
        f = frequency(args.frequency, stage/'frequency.csv')
        atomic_json(stage/'manifest.json', {'mode':args.mode,'downloaded_at':utcnow(),'dictionary':d,'frequency':f})
        (ROOT/'raw').rmdir()  # only the empty folder created by init_dirs
        os.replace(stage, ROOT/'raw')
    print(json.dumps(json.loads(manifest.read_text()), indent=2))

if __name__ == '__main__':
    main()
