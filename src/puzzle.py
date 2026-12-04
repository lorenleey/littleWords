"""Word search generator: actual vocabulary from Gold, no invented dictionary rows."""
import random
import re
import string


def make_puzzle(words, size=12, seed=None):
    rng=random.Random(seed)
    candidates=sorted({w.upper() for w in words if re.fullmatch('[A-Za-z]{3,10}',w) and len(w)<=size})
    rng.shuffle(candidates)
    grid=[['']*size for _ in range(size)]
    placed=[]
    for word in candidates[:50]:
        if len(placed)>=8: break
        options=[]
        for dr,dc in ((0,1),(1,0),(1,1),(1,-1)):
            for r in range(size):
                for c in range(size):
                    cells=[(r+i*dr,c+i*dc) for i in range(len(word))]
                    if all(0<=rr<size and 0<=cc<size and grid[rr][cc] in ('',ch) for (rr,cc),ch in zip(cells,word)):
                        options.append(cells)
        if not options: continue
        cells=rng.choice(options)
        for (r,c),ch in zip(cells,word): grid[r][c]=ch
        placed.append({'word':word,'cells':[list(x) for x in cells]})
    for r in range(size):
        for c in range(size):
            if not grid[r][c]: grid[r][c]=rng.choice(string.ascii_uppercase)
    return {'size':size,'grid':grid,'words':[x['word'] for x in placed],'placements':placed}
