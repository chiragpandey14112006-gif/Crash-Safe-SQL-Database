# Crash-Safe-SQL-Database



# minidb.py

[![Python](https://img.shields.io/badge/Python-3.8%2B-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Dependencies](https://img.shields.io/badge/Dependencies-Zero%20(Stdlib%20Only)-2ea44f?style=flat-square)](#)
[![Architecture](https://img.shields.io/badge/Storage-4KB%20B%2BTree%20%7C%20WAL%20%7C%20MVCC-0f172a?style=flat-square)](#architecture)

A single-file, zero-dependency, crash-safe embedded SQL database engine written entirely in the Python 3 standard library.

`minidb.py` implements core relational database internals from scratch in under 700 lines of Python: 4 KB paged binary storage, slotted B+ Trees with overflow chaining, CRC32-verified Write-Ahead Logging (WAL) with torn-write recovery, snapshot-isolation MVCC transactions, and a hand-written SQL lexer, recursive-descent parser, and execution engine.

---

## Features

- **4 KB Paged Binary Storage (`Pager`)**: Fixed 4096-byte pages with a CRC32-checksummed database header (`MINIDB01`), catalog page chains, and an in-memory page cache.
- **Slotted B+ Tree Engine (`BPlusTree`)**: On-disk slotted leaf pages with doubly linked sibling pointers (`next_leaf` / `prev_leaf`), binary-searched internal routing nodes, automatic leaf and parent splits, and overflow page chains for payloads larger than 1,400 bytes.
- **Crash-Safe Physical WAL**: Companion `.wal` file (`MWAL0001`) writing CRC32-protected full page frames (`MFRM`) flushed with `os.fsync()`. On startup, valid committed transactions are replayed and torn or corrupted WAL tails are truncated automatically.
- **MVCC Snapshot Isolation**: Versioned tuples (`xmin`, `xmax`, `deleted`, payload) provide non-blocking snapshot reads, first-committer-wins write-write conflict detection (`SerializationError`), and automatic dead-version pruning.
- **Custom SQL Frontend**: Hand-written tokenizer and recursive-descent AST parser supporting DDL, DML, boolean and arithmetic expressions, aggregates, `ORDER BY`, `LIMIT`, transactions, and `EXPLAIN`.
- **Zero External Dependencies**: Runs out of the box on Python 3 using only standard library modules (`struct`, `zlib`, `os`, `json`, `dataclasses`, `argparse`).

---

## Architecture

```text
SQL Query
   │
   ▼
Lexer & Recursive-Descent Parser ──► AST (CREATE, SELECT, INSERT, UPDATE, DELETE, TXN)
   │
   ▼
MiniDB Execution Engine & MVCC Manager (Snapshot Visibility, Conflict Detection, Version Pruning)
   │
   ▼
Slotted 4 KB B+ Tree Engine (Index Seek / Leaf Scan / Node Splits / Overflow Pages)
   │
   ▼
Pager + Physical Page-Image WAL (.db + .db.wal, CRC32 Frames, fsync, Checkpointing)
```

### On-Disk Binary Layout

| Component | Magic / Type | Details |
| :--- | :--- | :--- |
| **Page 0 Header** | `MINIDB01` | Tracks `page_size` (4096), `num_pages`, catalog pointer/length, `next_txn_id`, `next_row_id`, `checkpoint_lsn`, `wal_seq`, and CRC32 checksum. |
| **Page Types** | `0` to `4` | `0`: Header, `1`: Catalog (JSON schema chain), `2`: B+ Tree Internal, `3`: B+ Tree Leaf, `4`: Overflow. |
| **Leaf Page** | Slotted 4 KB | Header + forward-growing slot directory (`key`, `offset`, `length`) + backward-growing cell data. Inline cells up to `1400` bytes; larger payloads spill to overflow pages. |
| **WAL File** | `MWAL0001` | Header stores active `wal_seq`. Each frame (`MFRM`) stores `wal_seq`, `txn_id`, `lsn`, `page_id`, `commit_flag`, CRC32, and the full 4096-byte page image. |
| **Auto-Checkpoint** | Default `64` txns | Flushes committed WAL pages into the main `.db` file, increments `wal_seq`, updates Page 0, and resets the WAL. |

---

## Quick Start

Clone the repository and run directly with Python 3:

```bash
git clone [https://github.com/chiragpandey14112006-gif/minidb.git](https://github.com/chiragpandey14112006-gif/minidb.git)
cd minidb
```

### 1. Run Built-in Verification & Benchmark

Verify B+ Tree splits, MVCC isolation, write-write conflict detection, torn-WAL crash recovery, and checkpointing:

```bash
python minidb.py --self-test
```

Measure batched WAL+fsync write throughput and B+ Tree point lookup latency:

```bash
python minidb.py --bench
```

### 2. Interactive SQL REPL

```bash
python minidb.py app.db
```

```sql
minidb> CREATE TABLE accounts (id INT PRIMARY KEY, owner TEXT, balance FLOAT, active BOOL);
minidb> INSERT INTO accounts VALUES (1, 'Aarav', 12500.50, TRUE), (2, 'Meera', 8400.00, TRUE);
minidb> SELECT owner, balance FROM accounts WHERE balance > 9000 ORDER BY balance DESC LIMIT 5;
minidb> EXPLAIN SELECT * FROM accounts WHERE id = 1;
minidb> .verify
minidb> .checkpoint
minidb> .quit
```

**REPL Meta-Commands:**
- `.verify` - Validate Page 0 CRC32, B+ Tree depth balance, key ordering bounds, and leaf sibling chains.
- `.checkpoint` - Flush all committed WAL pages into the main database file and reset the WAL.
- `.quit` / `.exit` - Close the interactive shell.

### 3. One-Shot CLI Execution

Execute SQL statements directly from the shell and receive JSON output:

```bash
python minidb.py app.db --exec "SELECT COUNT(*), SUM(balance) FROM accounts;"
```

---

## Python Embedded API

Import `MiniDB` directly to embed transactions and query execution inside Python applications:

```python
from minidb import MiniDB, SerializationError

db = MiniDB("store.db", auto_checkpoint_txns=64)

db.execute("CREATE TABLE items (id INT PRIMARY KEY, name TEXT, price FLOAT)")
db.execute("INSERT INTO items VALUES (1, 'Keyboard', 3499.0), (2, 'Mouse', 1299.0)")

# Explicit MVCC snapshot transactions
t1 = db.begin()
t2 = db.begin()

db.execute("UPDATE items SET price = 3199.0 WHERE id = 1", txn=t2)
db.commit(t2)

# t1 still reads its consistent pre-update snapshot (3499.0)
print(db.execute("SELECT price FROM items WHERE id = 1", txn=t1))

# Conflicting write in t1 raises SerializationError
try:
    db.execute("UPDATE items SET price = 2999.0 WHERE id = 1", txn=t1)
except SerializationError:
    db.rollback(t1)

# Verify on-disk tree invariants and flush WAL
print(db.verify_integrity())
db.checkpoint()
```

---

## Supported SQL Subset

| Category | Supported Syntax |
| :--- | :--- |
| **Data Types** | `INT`, `FLOAT`, `TEXT`, `BOOL`, `NULL` |
| **DDL** | `CREATE TABLE name (col TYPE [PRIMARY KEY], ...)`, `DROP TABLE name` |
| **DML** | `INSERT INTO ... [(cols)] VALUES (...), (...)`, `SELECT ... FROM ... [WHERE ...] [ORDER BY col ASC\|DESC] [LIMIT n]`, `UPDATE ... SET ... [WHERE ...]`, `DELETE FROM ... [WHERE ...]` |
| **Expressions** | `=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `+`, `-`, `*`, `/`, `AND`, `OR`, `NOT`, `IS NULL`, `IS NOT NULL`, `--` line comments |
| **Aggregates** | `COUNT(*)`, `COUNT(col)`, `SUM(col)`, `MIN(col)`, `MAX(col)`, `AVG(col)` |
| **Transactions** | `BEGIN`, `COMMIT`, `ROLLBACK`, `CHECKPOINT` |
| **Diagnostics** | `EXPLAIN SELECT ...` (reports `BTREE_INDEX_SEEK(pk=...)` vs `BTREE_LEAF_SCAN`) |

---

## Current Constraints & Roadmap

`minidb.py` is intentionally minimal and focused on core storage and concurrency primitives. Current design constraints:

- At most one `INT PRIMARY KEY` per table (tables without an explicit PK receive an auto-incremented internal row ID); updating the primary key column in place is disallowed.
- Single-process concurrency model (no cross-process file locking).
- No `JOIN`, `GROUP BY`, `HAVING`, secondary indexes, or B+ Tree page reclamation (`VACUUM`) yet.

### Next Milestones
- [ ] Range scans (`WHERE id >= 10 AND id <= 50`) utilizing `BPlusTree.scan_all(min_key, max_key)` in the query planner
- [ ] Secondary indexes and nested-loop / hash `JOIN` support
- [ ] Page free-list allocation and `VACUUM` for reclaiming overflow and deleted version space
- [ ] `GROUP BY` and `HAVING` aggregation pipeline

---

## Author

Built by **Saksham Pandey** ([`@chiragpandey14112006-gif`](https://github.com/chiragpandey14112006-gif))
