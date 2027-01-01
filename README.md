# shard-minhash

Incremental JSONL deduplication across files, with a SQLite-backed MinHash LSH index and exact Jaccard verification.

Motivation: [OpenDCAI/DataFlow #407](https://github.com/OpenDCAI/DataFlow/issues/407) requests cross-file deduplication and discusses a persistent local index. This is an independent prototype investigating that use case, **not a patch merged into DataFlow**. The upstream issue includes prior work by other contributors; no upstream affiliation or acceptance is claimed.

## Usage

Python 3.10+, no third-party packages.

```bash
python shard_dedup.py --db local.sqlite ingest examples/shard-a.jsonl
python shard_dedup.py --db local.sqlite ingest examples/shard-b.jsonl
python shard_dedup.py --db local.sqlite export retained.jsonl
python shard_dedup.py --db local.sqlite export duplicates.jsonl --duplicates
```

The example contains five records across two files; the expected output is three retained records and two duplicate audit entries. Run the commands in a fresh working directory or remove only your own previously generated output files before rerunning.

Every nonblank line should be a JSON object with a nonempty string in `text` (or specify `--field`). The index retains the first accepted record in ingestion order and stores duplicate-to-retained links. A repeated byte-identical shard is skipped; changing index settings requires a new database. Output files are never overwritten.

## Design

1. NFKC normalization, case folding, whitespace normalization; character 5-grams work without language-specific tokenization.
2. 128 deterministic MinHash permutations, split into 32 bands of 4.
3. SQLite indexed band lookup proposes candidates; exact shingle Jaccard (default ≥0.8) checks each candidate before dropping it.
4. Each shard is committed in one transaction, with a content checksum. A malformed row or a changed source during ingestion rolls back the whole shard. The persisted configuration prevents inconsistent index parameters from mixing.

Test and reproduce:

```bash
python -m unittest discover -s tests -v
python benchmark.py
```

The benchmark fixture supplies 40 first-shard records and 40 second-shard records, including ten exact duplicates, ten punctuation-edited near duplicates and twenty distinct records. See `benchmark-result.json` for measured outcomes. The fixture is synthetic, not evidence of accuracy or scalability on production data. Tests exercise reopening the database between shards, reruns, malformed input rollback, configuration mismatch, Unicode normalization, exact verification and output overwrite protection.

## Limitations

MinHash LSH is approximate and can miss candidates; exact comparison protects against false positive LSH matches but only according to the configured normalization and shingle metric. This is greedy deduplication, not transitive duplicate clustering. It is single-machine and stores accepted source text, JSON records and buckets locally; database size and hashing costs scale with retained records. No PII removal is provided. The export audit contains local paths; review it before sharing. No real datasets or lab materials are included.

## Status and next steps

Initial prototype and regression tests are available. Independent maintainer reproduction, broader corpus evaluation and upstream review are pending. Contributions and issue reports are welcome.

On the included 80-record regression fixture, the tool retained all 60 expected records and identified 20 duplicates; ten unit and CLI integration tests passed. Results are limited to this fixture.

[ModelScope profile](https://modelscope.cn/profile/liupeiyu731)

## 中文
面向 JSONL 分片数据的持久化近重复清理工具，适合评测/训练数据预处理。在多个分片之间复用 SQLite 索引，使用 MinHash LSH 召回候选，再以精确 Jaccard 过滤，记录被去重行的来源与保留记录。独立实现，尚未提交或合入 DataFlow。
