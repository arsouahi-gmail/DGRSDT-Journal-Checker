"""
shrink_database.py
Deduplicates and compacts the DGRSDT database by bridging ISSNs and titles.
Properly merges predatory records that lack ISSN with their classified counterparts.
"""

import sqlite3
import time
from pathlib import Path

# Automatically detect which file has the original raw 'journal_entries' table
SRC_DB = None
for candidate in [Path("dgrsdt_journals.sqlite.old"), Path("dgrsdt_journals.sqlite")]:
    if candidate.exists():
        try:
            conn = sqlite3.connect(candidate)
            has_table = conn.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='journal_entries'").fetchone()
            conn.close()
            if has_table:
                SRC_DB = candidate
                break
        except Exception:
            pass

if not SRC_DB:
    raise FileNotFoundError(
        "Could not find the raw database containing 'journal_entries'. "
        "Make sure 'dgrsdt_journals.sqlite.old' or the original 'dgrsdt_journals.sqlite' is present."
    )

DST_DB = Path("dgrsdt_compact.sqlite")
if DST_DB.exists():
    DST_DB.unlink()

print(f"Reading from source database: {SRC_DB.resolve()} ({SRC_DB.stat().st_size / (1024*1024):.1f} MB)")
t0 = time.time()

src_conn = sqlite3.connect(SRC_DB)
src_conn.row_factory = sqlite3.Row
src_cur = src_conn.cursor()

dst_conn = sqlite3.connect(DST_DB)
dst_cur = dst_conn.cursor()

# 1. Create Lean Schema
dst_cur.executescript("""
PRAGMA journal_mode = OFF;
PRAGMA synchronous = 0;

CREATE TABLE journals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    title TEXT,
    title_norm TEXT,
    publisher TEXT,
    issn TEXT,
    eissn TEXT
);

CREATE TABLE journal_listings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    journal_id INTEGER NOT NULL,
    list_year INTEGER NOT NULL,
    category TEXT NOT NULL,
    sub_source TEXT NOT NULL,
    is_scopus INTEGER NOT NULL,
    domain TEXT NOT NULL,
    file_id INTEGER,
    page INTEGER,
    n INTEGER,
    FOREIGN KEY(journal_id) REFERENCES journals(id)
);

CREATE TABLE list_files (
    id INTEGER PRIMARY KEY,
    list_year INTEGER NOT NULL,
    category TEXT NOT NULL,
    sub_source TEXT NOT NULL,
    is_scopus INTEGER NOT NULL,
    domain TEXT NOT NULL,
    file_path TEXT NOT NULL
);

CREATE TABLE omitted_notices (
    id INTEGER PRIMARY KEY,
    list_year INTEGER NOT NULL,
    category TEXT NOT NULL,
    reason TEXT NOT NULL,
    file_path TEXT
);

CREATE TABLE predatory_urls (
    id INTEGER PRIMARY KEY,
    list_year INTEGER NOT NULL,
    kind TEXT NOT NULL,
    name TEXT,
    host TEXT NOT NULL,
    reg TEXT NOT NULL
);

CREATE TABLE predatory_publishers (
    id INTEGER PRIMARY KEY,
    list_year INTEGER NOT NULL,
    publisher TEXT NOT NULL,
    publisher_norm TEXT NOT NULL,
    file_id INTEGER,
    page INTEGER,
    n INTEGER
);

CREATE TABLE scopus_sources (
    issn TEXT PRIMARY KEY,
    source_id TEXT,
    publisher TEXT,
    active TEXT
);
""")

# 2. Copy metadata & auxiliary tables
print("Copying auxiliary tables...")
for tbl in ("list_files", "omitted_notices", "predatory_urls", "predatory_publishers", "scopus_sources"):
    try:
        rows = src_cur.execute(f"SELECT * FROM {tbl}").fetchall()
        if rows:
            cols = rows[0].keys()
            ph = ",".join("?" * len(cols))
            dst_cur.executemany(f"INSERT INTO {tbl} ({','.join(cols)}) VALUES ({ph})", [tuple(r) for r in rows])
            print(f"  ✓ {tbl}: {len(rows):,} rows")
    except sqlite3.OperationalError:
        pass

# 3. Deduplicate across years (Bridging ISSN + Title)
print("Loading raw journal entries...")
src_cur.execute("""
    SELECT id, list_year, category, sub_source, is_scopus, domain, 
           title, title_norm, publisher, issn, eissn, file_id, page, n 
    FROM journal_entries 
    ORDER BY id ASC
""")
raw_rows = src_cur.fetchall()
print(f"Loaded {len(raw_rows):,} raw records.")

# Words that are too generic to safely bridge on their own
GENERIC_TITLES = {
    "medicine", "science", "nature", "cell", "lancet", "plos one",
    "advances", "research", "proceedings", "bulletin", "letters",
    "communications", "review", "reviews", "case reports", "annals",
    "journal", "the journal", "open access"
}

def is_bridgeable_title(tn: str) -> bool:
    if not tn or len(tn) < 4:
        return False
    words = tn.split()
    if len(words) == 1:
        return len(tn) >= 8 and tn not in GENERIC_TITLES
    return tn not in GENERIC_TITLES

parent = {}
def find(a):
    while parent.setdefault(a, a) != a:
        parent[a] = parent[parent[a]]
        a = parent[a]
    return a

first_key = []
for r in raw_rows:
    ids = []
    # 1. Add ISSN keys
    for v in (r["issn"], r["eissn"]):
        if v:
            ids.append(("i", v))
    
    # 2. Add Title key (bridges predatory entries with classified entries)
    tn = r["title_norm"]
    if is_bridgeable_title(tn):
        ids.append(("t", tn))
    
    # 3. Fallback for unbridgeable records without ISSN
    if not ids:
        ids = [("t", tn or f"row_{r['id']}")]

    # Union all keys for this row together
    for k in ids[1:]:
        parent[find(k)] = find(ids[0])
    first_key.append(ids[0])

# Group rows by connected component
groups = {}
for r, k in zip(raw_rows, first_key):
    groups.setdefault(find(k), []).append(r)

print(f"Consolidated into {len(groups):,} unique journals.")

# 4. Insert consolidated journals & listings
j_batch = []
l_batch = []

for jid, (gk, rows) in enumerate(groups.items(), 1):
    ordered = sorted(rows, key=lambda x: -x["list_year"])

    title = max((r["title"] for r in ordered if r["title"]), key=len, default="")
    publisher = next((r["publisher"] for r in ordered if r["publisher"]), "")
    issn = next((r["issn"] for r in ordered if r["issn"]), None)
    eissn = next((r["eissn"] for r in ordered if r["eissn"]), None)
    title_norm = ordered[0]["title_norm"]

    j_batch.append((jid, title, title_norm, publisher, issn, eissn))

    for r in rows:
        l_batch.append((
            jid, r["list_year"], r["category"], r["sub_source"], 
            r["is_scopus"], r["domain"], r["file_id"], r["page"], r["n"]
        ))

dst_cur.executemany("INSERT INTO journals (id, title, title_norm, publisher, issn, eissn) VALUES (?, ?, ?, ?, ?, ?)", j_batch)
dst_cur.executemany("""
    INSERT INTO journal_listings (journal_id, list_year, category, sub_source, is_scopus, domain, file_id, page, n)
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
""", l_batch)

# 5. Build Compact FTS5 Index & Indexes
print("Rebuilding search indexes...")
dst_cur.executescript("""
CREATE VIRTUAL TABLE journals_fts USING fts5(
    title,
    publisher,
    content='journals',
    content_rowid='id',
    tokenize='unicode61 remove_diacritics 2',
    detail='none',
    columnsize=0
);

INSERT INTO journals_fts(journals_fts) VALUES('rebuild');

CREATE INDEX idx_j_issn ON journals(issn);
CREATE INDEX idx_j_eissn ON journals(eissn);
CREATE INDEX idx_jl_jid ON journal_listings(journal_id);
CREATE INDEX idx_jl_year ON journal_listings(list_year);
""")

# 6. Optimize and VACUUM
dst_cur.execute("INSERT INTO journals_fts(journals_fts) VALUES('optimize')")
dst_conn.commit()
dst_conn.close()

dst_conn = sqlite3.connect(DST_DB)
dst_conn.execute("VACUUM")
dst_conn.close()
src_conn.close()

final_size = DST_DB.stat().st_size / (1024 * 1024)
print(f"\n✓ Successfully generated {DST_DB.name} ({final_size:.1f} MB) in {time.time() - t0:.1f}s.")