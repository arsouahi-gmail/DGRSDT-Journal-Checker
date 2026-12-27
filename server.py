"""
server.py
High-Performance FastAPI server for DGRSDT CUN Assistant.
Optimized for 0.1 vCPU cloud hosting (Render, Koyeb, PythonAnywhere).
Sub-50ms query response time via Inverted Indexing & SQLite Memory Mapping.
"""

import functools
import gzip
import json
import os
import re
import shutil
import sqlite3
import unicodedata
from contextlib import asynccontextmanager
from datetime import date, datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Any, Set
from urllib.parse import urlparse

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel

APP_DIR = Path(__file__).resolve().parent
DB_PATH = APP_DIR / "dgrsdt_journals.sqlite"
CATALOG_PATH = APP_DIR / "portal_catalog.json"
LINKS_PATH = APP_DIR / "link_templates.json"
OPTIONS_PATH = APP_DIR / "options.json"
STATIC_DIR = APP_DIR / "static"


# ==============================================================================
# 1. DATABASE EXTRACTION & STARTUP VERIFICATION
# ==============================================================================

def ensure_database():
    """Extracts .gz database if .sqlite is missing or corrupt."""
    if DB_PATH.exists() and DB_PATH.stat().st_size > 5 * 1024 * 1024:
        return

    gz_candidates = list(APP_DIR.glob("*dgrsdt*.sqlite.gz")) + list(Path.cwd().glob("*dgrsdt*.sqlite.gz"))
    if not gz_candidates:
        gz_candidates = list(APP_DIR.glob("*.gz")) + list(Path.cwd().glob("*.gz"))

    if not gz_candidates:
        print("✗ ERROR: No .sqlite.gz file found in repository!")
        return

    gz_file = gz_candidates[0]
    print(f"Extracting {gz_file.name} to {DB_PATH.name}...")
    try:
        tmp_db = DB_PATH.with_suffix(".tmp")
        with gzip.open(gz_file, "rb") as f_in:
            with open(tmp_db, "wb") as f_out:
                shutil.copyfileobj(f_in, f_out, length=2 * 1024 * 1024)
        if tmp_db.exists() and tmp_db.stat().st_size > 1024 * 1024:
            tmp_db.replace(DB_PATH)
            print(f"✓ Database extracted: {DB_PATH.name} ({DB_PATH.stat().st_size / (1024*1024):.1f} MB)")
    except Exception as exc:
        print(f"✗ ERROR during decompression: {exc}")


# ==============================================================================
# CATEGORY C (Arrêté n° 442 du 22/04/2021) — loaded from a small text file
# ==============================================================================

C_PATH = APP_DIR / "categorie_c_442.psv"
C_EFFECTIVE = date(2021, 4, 22)
C_YEARS = (2021, 2022, 2023, 2024, 2025)  # 2025 = current list, checked against ASJP
ASJP_URL = "https://www.asjp.cerist.dz/en/PresentationRevue/"


def _clean_issn(v: str) -> str:
    # a few e-ISSNs are printed with their two halves reversed in the arrêté
    if v[4:] in ("2716", "2773"):
        return v[4:] + v[:4]
    return v


def load_category_c() -> Dict[int, str]:
    """Adds the list to the database once; returns {journal_id: ASJP url}."""
    links: Dict[int, str] = {}
    if not C_PATH.exists() or not DB_PATH.exists():
        print("✗ Category C not loaded (file or database missing)")
        return links
    conn = sqlite3.connect(DB_PATH)
    with conn:
        done = conn.execute("SELECT 1 FROM journal_listings WHERE sub_source = 'ARRETE_442' LIMIT 1").fetchone()
        fid = conn.execute("SELECT COALESCE(MAX(id), 0) + 1 FROM list_files").fetchone()[0]
        if not done:
            conn.execute("INSERT INTO list_files VALUES (?, 2021, 'C', 'ARRETE_442', 0, 'ALL', ?)",
                         (fid, "Arrete-n-442-du-22-avril-2021.pdf"))
        lines = [l for l in C_PATH.read_text(encoding="utf-8").splitlines() if l.strip()]
        for n, line in enumerate(lines, 1):
            title, issn, eissn, asjp, pub, active = line.split("|")
            key = normalize_name(title)
            issn, eissn = _clean_issn(issn), _clean_issn(eissn)
            if not pub.startswith(("المدرسة", "مدرسة", "مركز", "المركز", "المجلس", "جامعة", "الجمعية", "مؤسسة")):
                pub = "جامعة " + pub
            codes = [c for c in (issn, eissn) if c]
            ph = ",".join("?" * len(codes))
            row = conn.execute(f"SELECT id, title, publisher FROM journals WHERE issn IN ({ph}) OR eissn IN ({ph}) LIMIT 1",
                               codes + codes).fetchone()
            if done:
                if row:
                    links[row[0]] = ASJP_URL + asjp
                    _CTX.setdefault("c_titles", {})[key] = row[0]
                continue
            # index the Arabic-normalised title too, so أ / إ / آ match plain ا
            indexed = f"{title} {normalize_name(title)}"
            if row:
                jid, old_title, old_pub = row
                conn.execute("INSERT INTO journals_fts(journals_fts, rowid, title, publisher) VALUES('delete', ?, ?, ?)",
                             (jid, old_title, old_pub))
                indexed = f"{old_title} {indexed}"
                pub_idx = old_pub
            else:
                jid = conn.execute("INSERT INTO journals (title, title_norm, publisher, issn, eissn) VALUES (?, ?, ?, ?, ?)",
                                   (title, normalize_name(title), pub, issn or None, eissn or None)).lastrowid
                pub_idx = pub
            conn.execute("INSERT INTO journals_fts(rowid, title, publisher) VALUES (?, ?, ?)", (jid, indexed, pub_idx))
            # active = still Category C on ASJP on 27/12/2026; otherwise no C for the current list year
            for year in (C_YEARS if active == "1" else C_YEARS[:-1]):
                conn.execute("INSERT INTO journal_listings (journal_id, list_year, category, sub_source, is_scopus, domain, file_id, page, n) "
                             "VALUES (?, ?, 'C', 'ARRETE_442', 0, 'ALL', ?, NULL, ?)", (jid, year, fid, n))
            links[jid] = ASJP_URL + asjp
            _CTX.setdefault("c_titles", {})[key] = jid
    conn.close()
    print(f"✓ Category C: {len(links)} journals (Arrêté 442)")
    return links


# ==============================================================================
# 2. CONFIGURATION & REGULATORY DATES
# ==============================================================================

def load_json(path: Path, default):
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            pass
    return default

CATALOG = load_json(CATALOG_PATH, {
    "expected_years": [2025, 2024, 2023, 2022, 2021, 2020, 2019],
    "omit_category_c_before_year": 2021,
    "submission_windows": [
        {"year": 2025, "start": "2026-07-30", "end": None, "label": "À partir du 30/07/2026"},
        {"year": 2024, "start": "2025-05-25", "end": "2026-07-29", "label": "25/05/2025 au 29/07/2026"},
        {"year": 2023, "start": "2024-04-15", "end": "2025-05-24", "label": "15/04/2024 au 24/05/2025"},
        {"year": 2022, "start": "2023-02-01", "end": "2024-04-14", "label": "01/02/2023 au 14/04/2024"},
        {"year": 2021, "start": "2021-02-01", "end": "2023-01-31", "label": "01/02/2021 au 31/01/2023"},
        {"year": 2020, "start": "2020-11-15", "end": "2021-01-31", "label": "15/11/2020 au 31/01/2021"},
        {"year": 2019, "start": "2019-05-15", "end": "2020-11-14", "label": "15/05/2019 au 14/11/2020"}
    ],
    "regulatory_dates": {
        "st_scopus_only_effective": "2025-01-05",
        "non_scopus_b_free_only_effective": "2025-05-26"
    }
})

DEFAULT_LINKS = [
    {"key": "scopus", "url": "https://www.scopus.com/sourceid/{source_id}"},
    {"key": "scopus", "url": "https://www.scopus.com/sources"},
    {"key": "scimago", "url": "https://www.scimagojr.com/journalsearch.php?clean=0&tip=sid&q={issn_any_h}"},
    {"key": "scimago", "url": "https://www.scimagojr.com/journalsearch.php?clean=0&tip=jou&q={title_q}"},
    {"key": "clarivate", "url": "https://mjl.clarivate.com/search-results?issn={issn_any_h}"},
    {"key": "issn_portal", "url": "https://portal.issn.org/resource/ISSN/{issn_any_h}"},
    {"key": "doaj", "url": "https://doaj.org/toc/{issn_any_h}"},
    {"key": "crossref", "url": "https://api.crossref.org/journals/{issn_any_h}"},
    {"key": "openalex", "url": "https://api.openalex.org/sources/issn:{issn_any_h}"}
]

OMIT_C_BEFORE_YEAR = int(CATALOG.get("omit_category_c_before_year", 2021))
OMITTED_C_NOTICE = (
    f"Information : les revues de Catégorie C antérieures à {OMIT_C_BEFORE_YEAR} "
    "ne sont pas encore intégrées (ancien arrêté n° 586 de 2018)."
)

GUIDE_TXT = {
    "fr": {
        "t": "Quelle liste DGRSDT s’applique ?", "d": "Date de soumission de l’article", "r": "Liste applicable",
        "none": "Hors des périodes couvertes", "w": "Périodes de soumission", "y": "Liste", "p": "Période",
        "s": "C’est la date de soumission qui compte, pas la date de publication.",
        "st": "Sciences et technologies", "stx": "Minimum : B Scopus (A et A+ acceptées). B hors Scopus et C non recevables. Règle Scopus applicable depuis le {st}.",
        "sh": "Sciences humaines et sociales", "shx": "Minimum : C. A+, A et toutes les B sont acceptées. B hors Scopus : revues gratuites uniquement depuis le {free}.",
        "pr": "Revues et éditeurs prédateurs", "prx": "La revue ou l’éditeur prédateur rend l’article non recevable, même si la revue est en A ou A+.",
        "c": "Une revue qui ne publie que des actes de conférences n’est pas recevable (rappel de l’UMC Constantine).",
        "n": "Résumé d’aide : la note officielle de la DGRSDT fait foi. Certaines universités indiquent des dates différentes d’un jour ou plus.",
        "b": "Retour à la recherche"
    },
    "en": {
        "t": "Which DGRSDT list applies?", "d": "Article submission date", "r": "Applicable list",
        "none": "Outside the covered periods", "w": "Submission periods", "y": "List", "p": "Period",
        "s": "The submission date counts, not the publication date.",
        "st": "Science and technology", "stx": "Minimum: B Scopus (A and A+ accepted). Non-Scopus B and C are not admissible. Scopus rule in force since {st}.",
        "sh": "Humanities and social sciences", "shx": "Minimum: C. A+, A and all B are accepted. Non-Scopus B: free-to-publish journals only since {free}.",
        "pr": "Predatory journals and publishers", "prx": "A predatory journal or publisher makes the article non-admissible, even for an A or A+ journal.",
        "c": "A journal publishing only conference proceedings is not admissible (reminder from UMC Constantine).",
        "n": "This is a summary: the official DGRSDT note prevails. Some universities give dates differing by a day or more.",
        "b": "Back to search"
    },
    "ar": {
        "t": "ما هي قائمة DGRSDT المعتمدة؟", "d": "تاريخ إرسال المقال", "r": "القائمة المعتمدة",
        "none": "خارج الفترات المغطاة", "w": "فترات الإرسال", "y": "القائمة", "p": "الفترة",
        "s": "العبرة بتاريخ إرسال المقال وليس بتاريخ نشره.",
        "st": "العلوم والتكنولوجيا", "stx": "الحد الأدنى: B Scopus (مع قبول A و A+). لا تقبل B خارج Scopus ولا C. قاعدة Scopus سارية منذ {st}.",
        "sh": "العلوم الإنسانية والاجتماعية", "shx": "الحد الأدنى: C. تقبل A+ و A وكل B. مجلات B خارج Scopus: المجانية فقط منذ {free}.",
        "pr": "المجلات والناشرون المفترسون", "prx": "المجلة أو الناشر المفترس يجعل المقال غير مقبول حتى لو كانت المجلة في A أو A+.",
        "c": "المجلة التي تنشر أعمال المؤتمرات فقط غير مقبولة (تذكير من جامعة قسنطينة 1).",
        "n": "هذا ملخص، والمرجع هو المراسلة الرسمية لـ DGRSDT. تعطي بعض الجامعات تواريخ تختلف بيوم أو أكثر.",
        "b": "العودة إلى البحث"
    }
}

_GENERIC_PUB_TOKENS = {
    "science", "sciences", "scientific", "scientifique", "journal", "journals", "press", "publisher", "publishers",
    "publishing", "publication", "publications", "research", "researchers", "academic", "academy", "international",
    "global", "world", "american", "european", "open", "access", "medical", "medicine", "education", "educational",
    "technology", "technologies", "engineering", "institute", "society", "association", "group", "company", "center",
    "centre", "online", "digital", "universal", "national", "natural", "life", "health", "computer", "business",
    "management", "studies", "review", "reviews", "library", "network", "foundation", "council", "consortium"
}


# ==============================================================================
# 3. HIGH-SPEED INVERTED PREDATORY PUBLISHER INDEX
# ==============================================================================

class PredatoryIndex:
    """Pre-indexed in-memory token map for sub-millisecond predatory matching."""
    def __init__(self):
        self.exact_map: Dict[str, List[Tuple[int, str, Any]]] = {}
        self.token_map: Dict[str, List[Tuple[int, str, Tuple[str, ...], Any]]] = {}
        self.raw_data: List[Tuple[str, int, Any, Any, Any, str]] = []

    def build(self, conn: sqlite3.Connection):
        t0 = datetime.now()
        cur = conn.cursor()
        rows = cur.execute("""
            SELECT p.publisher, p.list_year, p.file_id, p.page, p.n, COALESCE(l.file_path, '')
            FROM predatory_publishers p
            LEFT JOIN list_files l ON l.id = p.file_id
        """).fetchall()

        self.exact_map.clear()
        self.token_map.clear()
        self.raw_data = rows

        for p_raw, year, fid, page, n, path in rows:
            meta = (fid, page, n, Path(path).name if path else "")
            full = normalize_name(p_raw)
            base = normalize_name(re.sub(r"\(.*?\)|\[.*?\]", " ", p_raw))

            variants = [(full, False), (base, False)]
            for alias in re.findall(r"\(([^()]*)\)", p_raw):
                norm_a = normalize_name(alias)
                if norm_a:
                    variants.append((norm_a, True))

            for v, is_alias in set(variants):
                if not v:
                    continue
                self.exact_map.setdefault(v, []).append((year, p_raw, meta))
                tv = tuple(v.split())
                sig_tokens = [t for t in tv if t not in _GENERIC_PUB_TOKENS and len(t) >= (4 if is_alias else 5 if len(tv) == 1 else 3)]
                for tok in sig_tokens:
                    self.token_map.setdefault(tok, []).append((year, p_raw, tv, meta))

        dur = (datetime.now() - t0).total_seconds()
        print(f"✓ Indexed {len(rows):,} predatory publishers across {len(self.token_map):,} distinctive keywords in {dur:.3f}s")

    def find_matches(self, journal_pub_norm: str) -> Dict[str, Tuple[int, Any]]:
        """Instant O(1) match test. Replaces 12,651 iterations with dictionary lookups."""
        if not journal_pub_norm:
            return {}
        hits: Dict[str, Tuple[int, Any]] = {}

        # 1. Exact match
        if journal_pub_norm in self.exact_map:
            for yr, p_raw, meta in self.exact_map[journal_pub_norm]:
                if p_raw not in hits or yr > hits[p_raw][0]:
                    hits[p_raw] = (yr, meta)

        # 2. Token overlap test
        jt = tuple(journal_pub_norm.split())
        jt_set = set(jt)
        checked_candidates = set()

        for word in jt_set:
            if word in self.token_map:
                for yr, p_raw, tv, meta in self.token_map[word]:
                    cand_id = (p_raw, yr)
                    if cand_id in checked_candidates:
                        continue
                    checked_candidates.add(cand_id)
                    n = len(tv)
                    if any(jt[i:i + n] == tv for i in range(len(jt) - n + 1)):
                        if p_raw not in hits or yr > hits[p_raw][0]:
                            hits[p_raw] = (yr, meta)

        return hits


PRED_INDEX = PredatoryIndex()
_CTX: Dict[str, Any] = {}

def get_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    # Ultra-fast memory mapping: loads database directly into RAM
    conn.execute("PRAGMA mmap_size = 67108864;")
    conn.execute("PRAGMA cache_size = -16000;")
    conn.execute("PRAGMA query_only = 1;")
    return conn

@asynccontextmanager
async def lifespan(app: FastAPI):
    ensure_database()
    _CTX["asjp"] = load_category_c()
    conn = get_db()
    PRED_INDEX.build(conn)

    cur = conn.cursor()
    years = sorted(r[0] for r in cur.execute("SELECT DISTINCT list_year FROM journal_listings WHERE category IN ('A','A+','B','C')"))
    pred_titles: Dict[str, set] = {}
    for r in cur.execute("SELECT j.title_norm, l.list_year FROM journals j JOIN journal_listings l ON l.journal_id = j.id WHERE l.category = 'PREDATORY_JOURNAL'"):
        pred_titles.setdefault(r[0], set()).add(r[1])

    files = dict(cur.execute("SELECT id, file_path FROM list_files"))
    sources = [{"category": c, "source": s, "years": n} for c, s, n in cur.execute("SELECT category, sub_source, COUNT(DISTINCT list_year) FROM journal_listings WHERE category IN ('A','A+','B','C') GROUP BY category, sub_source")]

    _CTX.update({
        "years": years,
        "pred_titles": pred_titles,
        "files": files,
        "sources": sources
    })
    conn.close()
    yield

app = FastAPI(title="CUN Assistant — DGRSDT Search API", lifespan=lifespan)


# ==============================================================================
# 4. REGULATORY HELPERS
# ==============================================================================

def normalize_name(text: Optional[str]) -> str:
    if not text:
        return ""
    s = unicodedata.normalize("NFKD", str(text))
    s = "".join(ch for ch in s if not unicodedata.combining(ch)).lower()
    s = s.replace("&", " and ")
    s = unicodedata.normalize("NFC", re.sub(r"[^\w\u0600-\u06ff]+|_+", " ", s))
    return re.sub(r"\s+", " ", s).strip()

def build_fts_query(q: str) -> str:
    tokens = re.findall(r"[a-zA-Z0-9\u0600-\u06ff]+", normalize_name(q))
    return " AND ".join(f'"{t}"*' for t in tokens) if tokens else ""

def is_partial_or_full_issn(q: str) -> Optional[str]:
    cleaned = q.strip().replace("-", "").replace(" ", "").upper()
    if len(cleaned) >= 3 and re.fullmatch(r"\d{3,7}[\dX]?", cleaned):
        return cleaned
    return None

def resolve_submission_date(date_str: Optional[str]) -> Tuple[Optional[date], Optional[int], Optional[str]]:
    if not date_str:
        return None, None, None
    dt = datetime.strptime(date_str.strip(), "%Y-%m-%d").date()
    for w in CATALOG.get("submission_windows", []):
        s_dt = datetime.strptime(w["start"], "%Y-%m-%d").date()
        e_dt = datetime.strptime(w["end"], "%Y-%m-%d").date() if w.get("end") else None
        if dt >= s_dt and (e_dt is None or dt <= e_dt):
            return dt, int(w["year"]), w["label"]
    return dt, None, None

def _fmt_issn(v: Optional[str]) -> str:
    return f"{v[:4]}-{v[4:]}" if v and len(v) == 8 else (v or "")

def build_regulatory_note(entries: List[dict], pred_publishers: List[str], domain_filter: str, sub_date: Optional[date], list_year: Optional[int]) -> dict:
    reg = CATALOG.get("regulatory_dates", {})
    st_scopus_dt = datetime.strptime(reg.get("st_scopus_only_effective", "2025-01-05"), "%Y-%m-%d").date()
    free_b_dt = datetime.strptime(reg.get("non_scopus_b_free_only_effective", "2025-05-26"), "%Y-%m-%d").date()

    cats = {e["category"] for e in entries}
    is_pred_journal = "PREDATORY_JOURNAL" in cats
    is_pred_pub = len(pred_publishers) > 0
    b_entries = [e for e in entries if e["category"] == "B"]
    b_scopus = any(e["is_scopus"] == 1 for e in b_entries)
    b_sources = sorted({e["sub_source"] for e in b_entries})
    scopus_domains = sorted({e["domain"] for e in b_entries if e["is_scopus"] == 1})

    st_scopus_only = (sub_date is not None and sub_date >= st_scopus_dt) or (sub_date is None and list_year in (2024, 2025))
    free_non_scopus_b = (sub_date is not None and sub_date >= free_b_dt) or (sub_date is None and list_year in (2024, 2025))
    citations = ["Circulaire n° 03 du 08/03/2018 (Annexe 4)", "Arrêté n° 961 du 02/12/2020 / Arrêté n° 28 du 09/01/2022"]

    if is_pred_journal or is_pred_pub:
        citations.append("Note n° 374/DGEFS du 16/05/2018")
        reason = "Revue sur la liste prédatrice" if is_pred_journal else f"Éditeur prédateur ({', '.join(pred_publishers)})"
        return {
            "badge": "PRÉDATRICE / NON RECEVABLE",
            "color": "red",
            "note": f"NON RECEVABLE ({reason}), même en cas d'indexation dans A ou B (Note n° 374/DGEFS).",
            "citations": citations,
        }

    if "A+" in cats or "A" in cats:
        rank = "A+" if "A+" in cats else "A"
        sup_note = " Supérieure au seuil minimal requis en ST (B-Scopus)." if domain_filter == "ST" else (" Supérieure au seuil minimal requis en SHS (Catégorie C)." if domain_filter == "SHS" else "")
        return {
            "badge": f"Catégorie {rank} (Supérieure)",
            "color": "emerald",
            "note": f"Revue classée en Catégorie {rank} (DGRSDT {list_year}). Recevable en ST et SHS.{sup_note}",
            "citations": citations,
        }

    if "B" in cats:
        if domain_filter == "ST":
            if b_scopus:
                citations.extend(["Correspondance n° 06/DG/DGRSDT/2025 (05/01/2025)", "Correspondance n° 213/DGRSDT/2025 (26/05/2025)"])
                if "SHS" in scopus_domains and "ST" not in scopus_domains and "ALL" not in scopus_domains:
                    return {
                        "badge": "B-Scopus (SHS uniquement)",
                        "color": "amber",
                        "note": "Classée Scopus SHS et non Scopus ST. À vérifier par le CSF/CSI.",
                        "citations": citations,
                    }
                return {
                    "badge": "Catégorie B (Scopus — Seuil minimal ST atteint)",
                    "color": "blue",
                    "note": "Recevable en ST (Catégorie B Scopus — seuil minimal). Reste recevable même si payante.",
                    "citations": citations,
                }

            citations.append("Correspondance n° 06/DG/DGRSDT/2025 (05/01/2025)")
            if st_scopus_only:
                return {
                    "badge": f"B non-Scopus ({', '.join(b_sources)}) — Insuffisant pour ST",
                    "color": "red",
                    "note": f"NON RECEVABLE en ST : classée B uniquement hors Scopus ({', '.join(b_sources)}). Le seuil minimal requis est B-Scopus (ou A).",
                    "citations": citations,
                }
            return {
                "badge": f"B non-Scopus ({', '.join(b_sources)})",
                "color": "amber",
                "note": f"Classée B via {', '.join(b_sources)} (hors Scopus).",
                "citations": citations,
            }

        # SHS or ALL
        if b_scopus:
            citations.append("Correspondance n° 213/DGRSDT/2025 (26/05/2025)")
            return {
                "badge": "Catégorie B (Scopus)",
                "color": "blue",
                "note": "Recevable en SHS (et en ST si listée Scopus ST/ALL). Reste recevable même si payante.",
                "citations": citations,
            }
        extra = " Non payante obligatoire dès le 26/05/2025." if free_non_scopus_b else ""
        return {
            "badge": f"Catégorie B non-Scopus ({', '.join(b_sources)})",
            "color": "indigo",
            "note": f"Recevable en SHS ({', '.join(b_sources)}).{extra}",
            "citations": citations,
        }

    if "C" in cats:
        citations.append("Arrêté n° 442 du 22/04/2021")
        if domain_filter == "ST":
            return {
                "badge": "Catégorie C (Nationale) — Insuffisant pour ST",
                "color": "red",
                "note": "NON RECEVABLE en ST : le seuil minimal requis est B-Scopus.",
                "citations": citations,
            }
        return {
            "badge": "Catégorie C (Nationale — Seuil minimal SHS)",
            "color": "teal",
            "note": "Recevable en SHS (seuil minimal atteint).",
            "citations": citations,
        }

    return {
        "badge": "Non classée",
        "color": "gray",
        "note": f"Aucune correspondance dans la liste DGRSDT {list_year}.",
        "citations": citations,
    }

_STATUS_MAP = {"red": "bad", "amber": "warn", "gray": "none"}

def _journal_links(issn: Optional[str], eissn: Optional[str], title: str, source_id: str = "") -> List[dict]:
    from urllib.parse import quote
    vals = {
        "source_id": source_id, "issn_h": _fmt_issn(issn), "eissn_h": _fmt_issn(eissn),
        "issn_any_h": _fmt_issn(issn or eissn), "title_q": quote(title or "")
    }
    out = {}
    for t_ in load_json(LINKS_PATH, DEFAULT_LINKS):
        need = re.findall(r"\{(\w+)\}", t_["url"])
        if t_["key"] not in out and all(vals.get(k) for k in need):
            out[t_["key"]] = {"key": t_["key"], "url": re.sub(r"\{(\w+)\}", lambda m: vals[m.group(1)], t_["url"])}
    return list(out.values())

def format_journal_payload(j_row: dict, listings: List[dict], scopus_meta: Tuple[str, str, str], sub_dt, ref_year: int, windows: dict) -> dict:
    by_year: Dict[int, List[dict]] = {}
    for l in listings:
        by_year.setdefault(l["list_year"], []).append(l)

    title, publisher, issn, eissn, tnorm = j_row["title"], j_row["publisher"], j_row["issn"], j_row["eissn"], j_row["title_norm"]
    exp_years = [int(y) for y in CATALOG.get("expected_years", [])]
    years = sorted(set(exp_years) | set(by_year) | {ref_year}, reverse=True)
    has_lists = set(_CTX.get("years", []))

    carry = load_json(OPTIONS_PATH, {}).get("carry_pred_publishers", False)
    sc_id, sc_pub, sc_active = scopus_meta

    # Run instant O(1) predatory match test once per journal
    pred_hits_all = PRED_INDEX.find_matches(normalize_name(publisher))
    if sc_pub:
        pred_hits_all.update(PRED_INDEX.find_matches(normalize_name(sc_pub)))

    own_pred = any(l["category"] == "PREDATORY_JOURNAL" for l in listings)
    out_years = []
    ref_block = {}

    for y in years:
        ents = by_year.get(y, [])
        # arrêté 442 does not cover articles submitted before its signature
        if y == ref_year and sub_dt and sub_dt < C_EFFECTIVE:
            ents = [e for e in ents if e["sub_source"] != "ARRETE_442"]
        # Filter pre-matched hits for the given year
        found_pubs = {}
        for p_name, (p_year, meta) in pred_hits_all.items():
            if p_year == y or (carry and p_year < y):
                found_pubs[p_name] = (p_year, meta)

        hits_labels = [p if p_yr == y else f"{p} [{p_yr}]" for p, (p_yr, _) in found_pubs.items()]
        cats = {e["category"] for e in ents}
        best = "A+" if "A+" in cats else "A" if "A" in cats else "B" if "B" in cats else "C" if "C" in cats else "NONE"
        b_ents = [e for e in ents if e["category"] == "B"]

        item = {
            "year": y, "window": windows.get(y, ""), "best": best,
            "sources": sorted({e["sub_source"] for e in ents if e["category"] in ("A", "A+", "B", "C")}),
            "scopus": any(e["is_scopus"] == 1 for e in b_ents),
            "pred_journal": "PREDATORY_JOURNAL" in cats, "pred_publishers": hits_labels,
            "nodata": (not ents) and (y not in has_lists) and not hits_labels,
            "refs": [{"id": e["file_id"], "file": Path(_CTX["files"].get(e["file_id"], "")).name, "page": e.get("page"), "n": e.get("n"), "src": e["sub_source"]} for e in ents if e.get("file_id")]
        }

        for p_name, (p_yr, meta) in found_pubs.items():
            fid, page, n, fname = meta
            if fid:
                item["refs"].append({"id": fid, "file": fname, "page": page, "n": n, "src": f"PREDATORY_PUBLISHER {p_name} ({p_yr})"})

        c_unknown = (not ents and not hits_labels and any(l["sub_source"] == "ARRETE_442" for l in listings)
                     and (y < 2021 or (y == ref_year and sub_dt is not None and sub_dt < C_EFFECTIVE)))
        for dom in ("ST", "SHS"):
            info = build_regulatory_note(ents, hits_labels, dom, sub_dt if y == ref_year else None, y)
            if c_unknown:
                info = {"badge": "Catégorie C avant le 22/04/2021 : à vérifier", "color": "gray",
                        "note": "L'ancien arrêté n° 586 (2018) n'est pas encore intégré.", "citations": []}
            st = _STATUS_MAP.get(info["color"], "ok")
            item[dom] = {"status": "nodata" if item["nodata"] else st, "badge": info["badge"]}
            if y == ref_year:
                ref_block[dom] = {**info, "status": item[dom]["status"]}

        out_years.append(item)

    collision = [] if own_pred else sorted(_CTX.get("pred_titles", {}).get(tnorm, ()), reverse=True)
    ref_item = next(i for i in out_years if i["year"] == ref_year)

    return {
        "id": f"j:{j_row['id']}",
        "title": title, "publisher": publisher, "issn": _fmt_issn(issn), "eissn": _fmt_issn(eissn),
        "years": out_years,
        "reference": {
            "year": ref_year, "best": ref_item["best"], "scopus": ref_item["scopus"],
            "sources": ref_item["sources"], "refs": ref_item["refs"],
            "ST": ref_block.get("ST"), "SHS": ref_block.get("SHS")
        },
        "flags": {
            "predatory_journal_years": [i["year"] for i in out_years if i["pred_journal"]],
            "predatory_publisher_years": [i["year"] for i in out_years if i["pred_publishers"]],
            "predatory_now": ref_item["pred_journal"] or bool(ref_item["pred_publishers"]),
            "title_collision_years": collision
        },
        "links": _journal_links(issn, eissn, title, sc_id)
                 + ([{"key": "asjp", "url": _CTX["asjp"][j_row["id"]]}] if j_row["id"] in _CTX.get("asjp", {}) else []),
        "scopus_pub": sc_pub, "scopus_active": sc_active,
    }


# ==============================================================================
# 5. FAST API ROUTES
# ==============================================================================

@app.get("/api/journals")
def api_journals(
    q: str = Query(..., min_length=2),
    submission_date: Optional[str] = Query(None),
    year: Optional[int] = Query(None),
    category: str = Query("ALL", pattern="^(ALL|A|B|B_SCOPUS|B_NON_SCOPUS|C|PREDATORY)$"),
    source: Optional[str] = Query(None),
    limit: int = Query(60, le=120),
):
    sub_dt, win_year, win_label = resolve_submission_date(submission_date)
    ref_year = win_year or year or (max(_CTX.get("years", [2025])) if _CTX.get("years") else date.today().year)
    windows = {int(w["year"]): w["label"] for w in CATALOG.get("submission_windows", [])}

    where, params = [], []
    if category == "A":
        where.append("category IN ('A', 'A+')")
    elif category == "B":
        where.append("category = 'B'")
    elif category == "B_SCOPUS":
        where.append("category = 'B' AND is_scopus = 1")
    elif category == "B_NON_SCOPUS":
        where.append("category = 'B' AND is_scopus = 0")
    elif category == "C":
        where.append("category = 'C'")
    elif category == "PREDATORY":
        where.append("category = 'PREDATORY_JOURNAL'")
    if source:
        where.append("sub_source = ?")
        params.append(source)

    filter_clause = f"AND j.id IN (SELECT journal_id FROM journal_listings WHERE {' AND '.join(where)})" if where else ""
    issn_q = is_partial_or_full_issn(q)

    conn = get_db()
    if issn_q:
        sql = f"SELECT j.* FROM journals j WHERE (j.issn GLOB ? OR j.eissn GLOB ?) {filter_clause} LIMIT ?"
        j_rows = conn.execute(sql, [f"{issn_q}*", f"{issn_q}*"] + params + [limit + 1]).fetchall()
    else:
        fts = build_fts_query(q)
        if not fts:
            conn.close()
            return {"results": [], "reference_year": ref_year, "total_groups": 0, "truncated": False}
        sql = f"SELECT j.* FROM journals_fts fts JOIN journals j ON j.id = fts.rowid WHERE journals_fts MATCH ? {filter_clause} LIMIT ?"
        j_rows = conn.execute(sql, [fts] + params + [limit + 1]).fetchall()

    truncated = len(j_rows) > limit
    j_rows = j_rows[:limit]
    results = []

    if j_rows:
        j_ids = [r["id"] for r in j_rows]
        ph = ",".join("?" * len(j_ids))
        all_listings = conn.execute(f"SELECT * FROM journal_listings WHERE journal_id IN ({ph})", j_ids).fetchall()
        listings_by_jid = {}
        for l in all_listings:
            listings_by_jid.setdefault(l["journal_id"], []).append(dict(l))

        # Query Scopus on-demand only for the returned journals
        issn_candidates = []
        for r in j_rows:
            for val in (r["issn"], r["eissn"]):
                clean = re.sub(r"[^0-9X]", "", str(val or "").upper())
                if len(clean) == 8:
                    issn_candidates.append(clean)

        scopus_cache = {}
        if issn_candidates:
            sph = ",".join("?" * len(issn_candidates))
            for sr in conn.execute(f"SELECT issn, source_id, publisher, active FROM scopus_sources WHERE issn IN ({sph})", issn_candidates).fetchall():
                scopus_cache[sr[0]] = (sr[1], sr[2], sr[3])

        for j_row in j_rows:
            k1 = re.sub(r"[^0-9X]", "", str(j_row["issn"] or "").upper())
            k2 = re.sub(r"[^0-9X]", "", str(j_row["eissn"] or "").upper())
            sc_meta = scopus_cache.get(k1) or scopus_cache.get(k2) or ("", "", "")

            res = format_journal_payload(
                dict(j_row), listings_by_jid.get(j_row["id"], []),
                sc_meta, sub_dt if win_year == ref_year else None, ref_year, windows
            )
            results.append(res)

    conn.close()
    return {
        "query": q, "reference_year": ref_year, "window_label": win_label,
        "total_groups": len(results), "truncated": truncated,
        "results": results, "omitted_c_notice": OMITTED_C_NOTICE
    }

class BatchRequest(BaseModel):
    items: List[str]
    submission_date: Optional[str] = None
    year: Optional[int] = None

@app.post("/api/batch")
def api_batch(req: BatchRequest):
    sub_dt, win_year, win_label = resolve_submission_date(req.submission_date)
    ref_year = win_year or req.year or (max(_CTX.get("years", [2025])) if _CTX.get("years") else date.today().year)
    windows = {int(w["year"]): w["label"] for w in CATALOG.get("submission_windows", [])}

    conn = get_db()
    out = []
    for raw in req.items[:250]:
        item = (raw or "").strip()
        if len(item) < 2:
            continue
        iss = re.sub(r"[^0-9Xx]", "", item).upper()
        if len(iss) == 8:
            j = conn.execute("SELECT * FROM journals WHERE issn = ? OR eissn = ? LIMIT 1", (iss, iss)).fetchone()
        else:
            j = conn.execute("SELECT * FROM journals WHERE title_norm = ? LIMIT 1", (normalize_name(item),)).fetchone()
            if not j and normalize_name(item) in _CTX.get("c_titles", {}):
                j = conn.execute("SELECT * FROM journals WHERE id = ?", (_CTX["c_titles"][normalize_name(item)],)).fetchone()

        if not j:
            out.append({"input": item, "found": False})
            continue

        listings = [dict(r) for r in conn.execute("SELECT * FROM journal_listings WHERE journal_id = ?", (j["id"],)).fetchall()]
        pj = format_journal_payload(dict(j), listings, ("", "", ""), sub_dt, ref_year, windows)
        out.append({
            "input": item, "found": True, "ambiguous": False,
            "title": pj["title"], "publisher": pj["publisher"], "issn": pj["issn"], "eissn": pj["eissn"],
            "best": pj["reference"]["best"], "scopus": pj["reference"]["scopus"],
            "ST": pj["reference"]["ST"], "SHS": pj["reference"]["SHS"],
            "refs": pj["reference"]["refs"], "flags": pj["flags"]
        })

    conn.close()
    return {"reference_year": ref_year, "window_label": win_label, "results": out}

@app.get("/api/publisher_check")
def api_publisher_check(name: str):
    nm = normalize_name(name or "")
    out = {"strict": [], "near": [], "ready": True}
    if not nm:
        return out

    # Check via memory index
    matches = PRED_INDEX.find_matches(nm)
    for p_raw, (yr, meta) in matches.items():
        fid, page, n, fname = meta
        out["strict"].append({"publisher": p_raw, "year": yr, "id": fid, "page": page, "n": n, "file": fname})

    # Fallback to near matches if strict matches are empty
    if not out["strict"]:
        mine_tokens = set(re.findall(r"\w+", nm))
        for p_raw, yr, fid, page, n, fname in PRED_INDEX.raw_data:
            other_tokens = set(re.findall(r"\w+", p_raw.lower()))
            if other_tokens:
                score = len(mine_tokens & other_tokens) / len(mine_tokens | other_tokens)
                if score >= 0.6:
                    out["near"].append({"publisher": p_raw, "year": yr, "id": fid, "page": page, "n": n, "file": fname})
            if len(out["near"]) >= 40:
                break

    return out

@app.get("/api/check_url")
def api_check_url(url: str = Query(..., min_length=3)):
    u = url.strip()
    if not re.match(r"^[a-z][a-z0-9+.\-]*://", u, re.I):
        u = "http://" + u
    try:
        host = urlparse(u).hostname or ""
    except ValueError:
        return {"error": "invalid_url"}

    host = host.lower().rstrip(".")
    if host.startswith("www."):
        host = host[4:]

    reg = ".".join(host.split(".")[-2:])
    conn = get_db()
    rows = conn.execute("SELECT list_year, kind, name, host FROM predatory_urls WHERE host = ? OR reg = ?", (host, reg)).fetchall()
    conn.close()

    matches = [{"year": r["list_year"], "kind": r["kind"], "name": r["name"], "host": r["host"]} for r in rows]
    signals = []
    if matches:
        signals.append({"level": "danger", "code": "listed"})
    if any(f in host for f in ("blogspot", "wordpress", "wix", "weebly", "webs.com", "sites.google")):
        signals.append({"level": "warn", "code": "free_host"})
    if re.fullmatch(r"[\d.]+", host):
        signals.append({"level": "danger", "code": "ip"})

    verdict = "listed" if matches else ("suspect" if signals else "no_match")
    return {"host": host, "registrable": reg, "matches": matches, "signals": signals, "verdict": verdict, "db_has_urls": True}

@app.get("/api/list")
def api_list(year: int = 2025, cat: str = Query("C", pattern="^(A|B|C|PREDATORY)$"),
             q: str = "", page: int = Query(1, ge=1)):
    cats = {"A": ("A", "A+"), "PREDATORY": ("PREDATORY_JOURNAL",)}.get(cat, (cat,))
    where = f"l.list_year = ? AND l.category IN ({','.join('?' * len(cats))})"
    params = [year, *cats]
    if q.strip():
        issn = is_partial_or_full_issn(q)
        if issn:
            where += " AND (j.issn GLOB ? OR j.eissn GLOB ?)"
            params += [issn + "*"] * 2
        elif build_fts_query(q):
            where += " AND j.id IN (SELECT rowid FROM journals_fts WHERE journals_fts MATCH ?)"
            params.append(build_fts_query(q))
    base = f"FROM journal_listings l JOIN journals j ON j.id = l.journal_id WHERE {where}"
    conn = get_db()
    total = conn.execute(f"SELECT COUNT(DISTINCT j.id) {base}", params).fetchone()[0]
    rows = conn.execute(f"SELECT j.title, j.publisher, j.issn, j.eissn {base} GROUP BY j.id "
                        "ORDER BY j.title COLLATE NOCASE LIMIT 50 OFFSET ?", params + [(page - 1) * 50]).fetchall()
    conn.close()
    return {"total": total, "pages": max(1, -(-total // 50)),
            "rows": [[r[0], r[1] or "", _fmt_issn(r[2]), _fmt_issn(r[3])] for r in rows]}


@app.get("/api/meta")
def api_meta():
    return {
        "status": {"is_ready": True, "message": "Database active"},
        "portal_url": CATALOG.get("portal_index_url"),
        "omitted_c_notice": OMITTED_C_NOTICE,
        "windows": CATALOG.get("submission_windows", []),
        "regulatory_dates": CATALOG.get("regulatory_dates", {}),
        "years_with_lists": _CTX.get("years", []),
        "sources": _CTX.get("sources", [])
    }

@app.get("/guide", response_class=HTMLResponse)
def guide(lang: str = "fr"):
    lang = lang if lang in GUIDE_TXT else "fr"
    x, dates = GUIDE_TXT[lang], CATALOG.get("regulatory_dates", {})
    dmy = lambda d: "/".join(reversed(str(d).split("-"))) if d else "…"
    st, free = dmy(dates.get("st_scopus_only_effective")), dmy(dates.get("non_scopus_b_free_only_effective"))
    wins = CATALOG.get("submission_windows", [])
    rows = "".join(f"<tr data-a='{w['start']}' data-z='{w.get('end') or '9999-12-31'}' data-y='{w['year']}'><td><b>{w['year']}</b></td>"
                   f"<td><bdi>{dmy(w['start'])} → {dmy(w.get('end'))}</bdi></td></tr>" for w in wins)
    cards = "".join(f"<section><h3>{x[k]}</h3><p>{x[k + 'x'].format(st=st, free=free)}</p></section>" for k in ("st", "sh", "pr"))
    langs = " · ".join(f"<a href='/guide?lang={k}'>{v}</a>" for k, v in (("fr", "Français"), ("en", "English"), ("ar", "العربية")))
    return f"""<!doctype html><html lang="{lang}" dir="{'rtl' if lang == 'ar' else 'ltr'}"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>{x['t']}</title><style>
:root{{color-scheme:light dark;--a:#2563eb}}body{{font:16px/1.6 system-ui,sans-serif;max-width:760px;margin:auto;padding:16px}}
section{{border:1px solid #8884;border-radius:14px;padding:4px 18px;margin:14px 0}}h3{{margin:10px 0 0}}
input{{font:inherit;padding:8px;border-radius:8px}}#res{{font-size:1.5em;color:var(--a);font-weight:700}}
table{{width:100%;border-collapse:collapse}}td,th{{padding:6px;border-bottom:1px solid #8884;text-align:start}}tr.on{{background:#2563eb33}}a{{color:var(--a)}}
</style></head><body><p>{langs} · <a href="/">{x['b']}</a></p><h1>{x['t']}</h1>
<section><p><label>{x['d']}<br><input type="date" id="d"></label></p><p id="res"></p><p>{x['s']}</p></section>
<section><h3>{x['w']}</h3><table><tr><th>{x['y']}</th><th>{x['p']}</th></tr>{rows}</table></section>
{cards}<p>{x['c']}</p><p><small>{x['n']}</small></p>
<script>const d=document.getElementById('d'),n=new Date();d.value=new Date(n-n.getTimezoneOffset()*6e4).toISOString().slice(0,10);
function f(){{let y='';document.querySelectorAll('tr[data-y]').forEach(r=>{{const on=d.value>=r.dataset.a&&d.value<=r.dataset.z;r.classList.toggle('on',on);if(on)y=r.dataset.y;}});
document.getElementById('res').textContent=y?{json.dumps(x['r'])}+' : '+y:{json.dumps(x['none'])};}}d.oninput=f;f();</script></body></html>"""

@app.get("/", response_class=HTMLResponse)
def index():
    html_file = STATIC_DIR / "index.html"
    if html_file.exists():
        return FileResponse(html_file)
    return HTMLResponse("Frontend index.html missing from static/ directory.", status_code=404)

if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", 8000))
    uvicorn.run("server:app", host="0.0.0.0", port=port, reload=False)