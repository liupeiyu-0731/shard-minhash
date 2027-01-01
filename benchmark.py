"""Deterministic regression fixture; not a real-world accuracy benchmark."""
import json
import tempfile
from pathlib import Path
from shard_dedup import Index

def run():
    with tempfile.TemporaryDirectory() as tmp:
        root=Path(tmp)
        # Distinct long strings with deterministic edits; labels are authored, not inferred.
        import random
        import string
        rng=random.Random(17)
        records=[" ".join("".join(rng.choices(string.ascii_lowercase,k=8)) for _ in range(12)) for _ in range(60)]
        a=root/"shard_a.jsonl"; b=root/"shard_b.jsonl"
        def write(path, rows):
            path.write_text("".join(json.dumps({"id":id,"text":text})+"\n" for id,text in rows))
        write(a,[(f"a-{i}",s) for i,s in enumerate(records[:40])])
        write(b,[(f"exact-{i}",s) for i,s in enumerate(records[:10])] +
                [(f"near-{i}",s+"!") for i,s in enumerate(records[10:20],10)] +
                [(f"unique-{i}",s) for i,s in enumerate(records[40:],40)])
        with Index(root/"index.sqlite") as index:
            ra=index.ingest(a)
        with Index(root/"index.sqlite") as index:
            rb=index.ingest(b)
            replay=index.ingest(b)
            got={json.loads(s[0])["id"] for s in index.db.execute("SELECT row_json FROM docs")}
        expected={f"a-{i}" for i in range(40)} | {f"unique-{i}" for i in range(40,60)}
        return {"fixture":"deterministic synthetic labeled regression, not a production benchmark",
                "shard_a":{k:v for k,v in ra.items() if k!="source"},
                "shard_b":{k:v for k,v in rb.items() if k!="source"},
                "repeat_input_skipped":replay["skipped"],
                "expected_kept":len(expected),"actual_kept":len(got),
                "false_removals":sorted(expected-got),"missed_duplicates":sorted(got-expected)}
if __name__=="__main__": print(json.dumps(run(),indent=2))
