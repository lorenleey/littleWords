import json
from common import ROOT
for folder in ('raw','reports','state'):
    for p in sorted((ROOT/folder).glob('*.json')):
        data=json.loads(p.read_text())
        data.pop('cursor',None)
        print(f'\n--- {p.relative_to(ROOT)} ---\n{json.dumps(data,ensure_ascii=False,indent=2)}')
