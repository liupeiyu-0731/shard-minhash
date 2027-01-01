import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

class CliTests(unittest.TestCase):
    def test_example_two_processes_and_export(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            db = root / "index.sqlite"
            def run(*args):
                return subprocess.run(
                    [sys.executable, str(ROOT/"shard_dedup.py"), "--db", str(db), *map(str,args)],
                    check=True, capture_output=True, text=True
                )
            a = json.loads(run("ingest",ROOT/"examples/shard-a.jsonl").stdout)
            b = json.loads(run("ingest",ROOT/"examples/shard-b.jsonl").stdout)
            self.assertEqual((a["kept"],b["kept"],b["duplicates"]),(2,1,2))
            run("export",root/"retained.jsonl")
            run("export",root/"duplicates.jsonl","--duplicates")
            kept = [json.loads(row)["id"] for row in (root/"retained.jsonl").read_text().splitlines()]
            self.assertEqual(kept,["a1","a2","b3"])
            self.assertEqual(len((root/"duplicates.jsonl").read_text().splitlines()),2)
            self.assertTrue(json.loads(run("ingest",ROOT/"examples/shard-b.jsonl").stdout)["skipped"])

if __name__ == "__main__":
    unittest.main()
