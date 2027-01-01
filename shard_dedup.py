"""Incremental near-duplicate detection across JSONL shards."""
import argparse
import hashlib
import json
import math
import os
import random
import re
import sqlite3
import tempfile
import unicodedata
from dataclasses import asdict, dataclass
from pathlib import Path

PRIME = (1 << 61) - 1

@dataclass(frozen=True)
class Config:
    field: str = "text"
    threshold: float = 0.8
    ngram: int = 5
    num_perm: int = 128
    bands: int = 32
    seed: int = 17
    version: int = 1

    def __post_init__(self):
        if not 0 < self.threshold <= 1:
            raise ValueError("threshold must be in (0, 1]")
        if self.ngram < 1 or self.bands < 1 or self.num_perm < 1 or self.num_perm % self.bands:
            raise ValueError("positive ngram; num_perm divisible by bands required")
        if not self.field: raise ValueError("field must be nonempty")

def normalize(text):
    return re.sub(r"\s+", " ", unicodedata.normalize("NFKC", text).casefold()).strip()

def shingles(text, n):
    text = normalize(text)
    if not text: raise ValueError("empty text")
    return {text[i:i+n] for i in range(max(1, len(text)-n+1))}

def exact_jaccard(a, b):
    return len(a & b) / len(a | b)

def hash64(s):
    return int.from_bytes(hashlib.blake2b(s.encode(), digest_size=8).digest(), "big") % PRIME

class Index:
    def __init__(self, path, config=Config()):
        self.config = config
        rng = random.Random(config.seed)
        self.coeffs = [(rng.randrange(1,PRIME), rng.randrange(PRIME)) for _ in range(config.num_perm)]
        self.db = sqlite3.connect(path)
        try:
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.executescript("""
              CREATE TABLE IF NOT EXISTS config(id INTEGER PRIMARY KEY CHECK(id=1), value TEXT NOT NULL);
              CREATE TABLE IF NOT EXISTS docs(id INTEGER PRIMARY KEY, source TEXT, line INTEGER,
                row_json TEXT NOT NULL, normalized TEXT NOT NULL UNIQUE);
              CREATE TABLE IF NOT EXISTS buckets(band INTEGER, fingerprint TEXT, doc_id INTEGER REFERENCES docs(id),
                PRIMARY KEY(band,fingerprint,doc_id));
              CREATE TABLE IF NOT EXISTS shards(digest TEXT PRIMARY KEY, source TEXT, processed INTEGER, kept INTEGER);
              CREATE TABLE IF NOT EXISTS duplicates(source TEXT, line INTEGER, kept_id INTEGER REFERENCES docs(id), similarity REAL);
            """)
            value = json.dumps(asdict(config), sort_keys=True)
            with self.db:
                self.db.execute("INSERT OR IGNORE INTO config VALUES(1,?)", (value,))
                if self.db.execute("SELECT value FROM config WHERE id=1").fetchone()[0] != value:
                    raise ValueError("index parameters differ; use a new index or matching configuration")
        except BaseException:
            self.db.close()
            raise

    def close(self):
        self.db.close()

    def __enter__(self): return self
    def __exit__(self, *exc): self.close()

    def fingerprint(self, values):
        hashes = [hash64(s) for s in values]
        signature = [min((a*h+b)%PRIME for h in hashes) for a,b in self.coeffs]
        rows = self.config.num_perm//self.config.bands
        return [(i//rows, hashlib.blake2b(b"".join(v.to_bytes(8,"big") for v in signature[i:i+rows]),digest_size=16).hexdigest())
                for i in range(0,len(signature),rows)]

    def find_match(self, normalized, values, bands):
        found = self.db.execute("SELECT id FROM docs WHERE normalized=?", (normalized,)).fetchone()
        if found: return found[0], 1.0
        ids = set()
        for band, fp in bands:
            ids.update(row[0] for row in self.db.execute(
                "SELECT doc_id FROM buckets WHERE band=? AND fingerprint=?", (band, fp)))
        best = None
        for doc_id in sorted(ids):
            text = self.db.execute("SELECT normalized FROM docs WHERE id=?", (doc_id,)).fetchone()[0]
            s = exact_jaccard(values, shingles(text,self.config.ngram))
            if s >= self.config.threshold and (best is None or s > best[1]):
                best = (doc_id,s)
        return best

    def ingest(self, source):
        path = Path(source)
        # Two passes over the same open file. The second checksum detects mutations before commit.
        with path.open("rb") as f:
            checksum = hashlib.sha256()
            for buf in iter(lambda: f.read(1<<20), b""): checksum.update(buf)
            digest = checksum.hexdigest()
            f.seek(0)
            source = str(path.resolve())
            processed=kept=0
            try:
                self.db.execute("BEGIN IMMEDIATE")
                existing = self.db.execute("SELECT processed,kept FROM shards WHERE digest=?", (digest,)).fetchone()
                if existing:
                    self.db.commit()
                    return {"source":source, "skipped":True, "processed":existing[0], "kept":existing[1]}
                check = hashlib.sha256()
                for line_number, line in enumerate(f,1):
                    check.update(line)
                    if not line.strip(): continue
                    try:
                        row = json.loads(line)
                        text = row[self.config.field]
                        if not isinstance(text,str): raise ValueError("text must be a string")
                        normal = normalize(text)
                        values = shingles(normal,self.config.ngram)
                    except (ValueError,KeyError,TypeError,UnicodeError) as exc:
                        raise ValueError(f"{source}:{line_number}: {exc}") from exc
                    processed += 1
                    bands = self.fingerprint(values)
                    match = self.find_match(normal, values, bands)
                    if match:
                        self.db.execute("INSERT INTO duplicates VALUES(?,?,?,?)", (source,line_number,*match))
                    else:
                        new = self.db.execute("INSERT INTO docs(source,line,row_json,normalized) VALUES(?,?,?,?)",
                            (source,line_number,json.dumps(row,ensure_ascii=False),normal)).lastrowid
                        self.db.executemany("INSERT INTO buckets VALUES(?,?,?)", [(i,h,new) for i,h in bands])
                        kept += 1
                if check.hexdigest()!=digest:
                    raise ValueError("input changed while ingesting; transaction rolled back")
                self.db.execute("INSERT INTO shards VALUES(?,?,?,?)",(digest,source,processed,kept))
                self.db.commit()
            except BaseException:
                self.db.rollback()
                raise
            return {"source":source,"skipped":False,"processed":processed,"kept":kept,
                    "duplicates":processed-kept}

    def export(self, output, duplicates=False):
        dest = Path(output)
        if dest.exists(): raise FileExistsError(f"refusing to overwrite {dest}")
        query = ("SELECT source,line,kept_id,similarity FROM duplicates ORDER BY rowid" if duplicates
                 else "SELECT row_json FROM docs ORDER BY id")
        temp = None
        try:
            with tempfile.NamedTemporaryFile(mode="w",encoding="utf8",dir=dest.parent,delete=False) as f:
                temp=Path(f.name)
                for row in self.db.execute(query):
                    value=json.dumps(dict(zip(("source","line","kept_id","similarity"),row)),ensure_ascii=False) if duplicates else row[0]
                    f.write(value+"\n")
            # Do not clobber an existing destination even if another process created it.
            os.link(temp,dest)
        finally:
            if temp is not None: temp.unlink(missing_ok=True)

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db",required=True)
    parser.add_argument("--threshold",type=float,default=.8)
    parser.add_argument("--field",default="text")
    sub=parser.add_subparsers(dest="cmd",required=True)
    ingest=sub.add_parser("ingest"); ingest.add_argument("paths",nargs="+")
    export=sub.add_parser("export"); export.add_argument("output"); export.add_argument("--duplicates",action="store_true")
    args=parser.parse_args()
    with Index(args.db,Config(field=args.field,threshold=args.threshold)) as index:
        if args.cmd=="ingest":
            for path in args.paths: print(json.dumps(index.ingest(path),ensure_ascii=False))
        else: index.export(args.output,args.duplicates)

if __name__ == "__main__": main()
