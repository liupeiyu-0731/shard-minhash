import json
import tempfile
import unittest
from pathlib import Path
from shard_dedup import Config, Index, normalize, shingles, exact_jaccard

class DedupTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.root=Path(self.tmp.name)
        self.db=self.root/"index.sqlite"
    def tearDown(self): self.tmp.cleanup()
    def shard(self,name,items):
        path=self.root/name
        path.write_text("".join(json.dumps({"text":text,"id":i},ensure_ascii=False)+"\n" for i,text in enumerate(items)),encoding="utf8")
        return path
    def test_cross_shard_persistence(self):
        a=self.shard("a.jsonl",["An evaluation records the tool input and output in deterministic order."])
        b=self.shard("b.jsonl",["An evaluation records the tool input and output in deterministic order!", "SQLite stores rows in a transactional database."])
        with Index(self.db) as i: self.assertEqual(i.ingest(a)["kept"],1)
        with Index(self.db) as i:
            self.assertEqual(i.ingest(b)["duplicates"],1)
            i.export(self.root/"all.jsonl")
            i.export(self.root/"audit.jsonl",duplicates=True)
            self.assertEqual(len((self.root/"all.jsonl").read_text().splitlines()),2)
            self.assertEqual(json.loads((self.root/"audit.jsonl").read_text())["kept_id"],1)
    def test_same_file_reingest(self):
        a=self.shard("a.jsonl",["one","two"])
        with Index(self.db) as i:
            self.assertTrue(not i.ingest(a)["skipped"])
            self.assertTrue(i.ingest(a)["skipped"])
            self.assertEqual(i.db.execute("SELECT COUNT(*) FROM docs").fetchone()[0],2)
    def test_malformed_rollback(self):
        a=self.shard("a.jsonl",["valid first row"])
        with a.open("a") as f:f.write("broken json\n")
        with Index(self.db) as i:
            with self.assertRaises(ValueError): i.ingest(a)
            self.assertEqual(i.db.execute("SELECT COUNT(*) FROM docs").fetchone()[0],0)
            self.assertEqual(i.db.execute("SELECT COUNT(*) FROM buckets").fetchone()[0],0)
    def test_config_rejected(self):
        with Index(self.db): pass
        with self.assertRaises(ValueError): Index(self.db,Config(threshold=.9))
    def test_unicode_normalization(self):
        a=self.shard("a.jsonl",["ＡＢＣ  测试","abc 测试"])
        with Index(self.db) as i:self.assertEqual(i.ingest(a)["kept"],1)
    def test_jaccard_rejects_candidate(self):
        a=self.shard("a.jsonl",["abcdefgh"])
        with Index(self.db,Config(threshold=.95)) as i:
            i.ingest(a)
            normal=normalize("abcdefgi")
            values=shingles(normal,5)
            # Force a bucket collision to exercise second-stage exact filtering.
            fp=i.fingerprint(values)
            i.db.executemany("INSERT OR IGNORE INTO buckets VALUES(?,?,1)",fp)
            self.assertIsNone(i.find_match(normal,values,fp))
    def test_export_no_overwrite(self):
        out=self.root/"out.jsonl"; out.write_text("preserve")
        with Index(self.db) as i:
            with self.assertRaises(FileExistsError):i.export(out)
        self.assertEqual(out.read_text(),"preserve")
    def test_bad_field(self):
        a=self.root/"a.jsonl"; a.write_text('{"text":null}\n')
        with Index(self.db) as i:
            with self.assertRaises(ValueError):i.ingest(a)
    def test_short_unicode_text(self):
        a=self.shard("a.jsonl",["猫","狗","猫"])
        with Index(self.db) as i:self.assertEqual(i.ingest(a)["kept"],2)
if __name__=="__main__":unittest.main()
