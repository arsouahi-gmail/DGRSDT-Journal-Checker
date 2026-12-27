"""
server.py
Lightweight FastAPI server for DGRSDT CUN Assistant.
Optimized for cloud hosting (Render, Koyeb, PythonAnywhere).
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
from typing import Dict, List, Optional, Tuple, Any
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
    """Extracts .gz database if .sqlite is missing or empty, with clear logging."""
    print("=== [DATABASE CHECK] ===")
    print(f"Current working directory : {Path.cwd()}")
    print(f"App directory             : {APP_DIR}")

    # Check if a valid .sqlite already exists (> 5 MB)
    if DB_PATH.exists() and DB_PATH.stat().st_size > 5 * 1024 * 1024:
        print(f"✓ Found existing database: {DB_PATH.name} ({DB_PATH.stat().st_size / (1024*1024):.1f} MB)")
        return

    # Look for .sqlite.gz (case-insensitive search in APP_DIR and root)
    gz_candidates = list(APP_DIR.glob("*dgrsdt*.sqlite.gz")) + list(Path.cwd().glob("*dgrsdt*.sqlite.gz"))
    if not gz_candidates:
        gz_candidates = list(APP_DIR.glob("*.gz")) + list(Path.cwd().glob("*.gz"))

    if not gz_candidates:
        print("✗ ERROR: No .sqlite.gz file found in repository!")
        print("Files present in directory:", [f.name for f in APP_DIR.iterdir()])
        return

    gz_file = gz_candidates[0]
    print(f"Found archive: {gz_file.name} ({gz_file.stat().st_size / (1024*1024):.1f} MB)")

    # Check if it's a Git LFS pointer text file (happens if Git LFS wasn't pulled)
    with open(gz_file, "rb") as check_f:
        header = check_f.read(100)
        if b"version https://git-lfs" in header:
            print("✗ ERROR: The .gz file on GitHub is a Git LFS text pointer, not the actual binary data.")
            return

    try:
        tmp_db = DB_PATH.with_suffix(".tmp")
        print(f"Decompressing {gz_file.name} to {DB_PATH.name}...")
        with gzip.open(gz_file, "rb") as f_in:
            with open(tmp_db, "wb") as f_out:
                shutil.copyfileobj(f_in, f_out, length=1024 * 1024)

        if tmp_db.exists() and tmp_db.stat().st_size > 1024 * 1024:
            if DB_PATH.exists():
                DB_PATH.unlink()
            tmp_db.replace(DB_PATH)
            print(f"✓ Database successfully extracted: {DB_PATH.name} ({DB_PATH.stat().st_size / (1024*1024):.1f} MB)")
        else:
            print("✗ ERROR: Decompressed file is too small or corrupt.")
    except Exception as exc:
        print(f"✗ ERROR during decompression: {exc}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    ensure_database()
    yield


app = FastAPI(title="CUN Assistant — DGRSDT Search API", lifespan=lifespan)


# ==============================================================================
# 2. CATALOGS & REGULATORY CONFIGURATION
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
    "sont temporairement omises (annexes scannées — OCR ultérieur)."
)

# Text definitions for the /guide endpoint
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


# ==============================================================================
# 3. HELPER FUNCTIONS & REGULATORY ENGINE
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

_GENERIC_PUB_TOKENS = {
    "science", "sciences", "scientific", "scientifique", "journal", "journals", "press", "publisher", "publishers",
    "publishing", "publication", "publications", "research", "researchers", "academic", "academy", "international",
    "global", "world", "american", "european", "open", "access", "medical", "medicine", "education", "educational",
    "technology", "technologies", "engineering", "institute", "society", "association", "group", "company", "center",
    "centre", "online", "digital", "universal", "national", "natural", "life", "health", "computer", "business",
    "management", "studies", "review", "reviews", "library", "network", "foundation", "council", "consortium"
}

@functools.lru_cache(maxsize=1024)
def _pred_variants(p_raw: str) -> tuple:
    out = []
    full = normalize_name(p_raw)
    base = normalize_name(re.sub(r"\(.*?\)|\[.*?\]", " ", p_raw))
    for v, alias in [(full, False), (base, False)] + [(normalize_name(a), True) for a in re.findall(r"\(([^()]*)\)", p_raw)]:
        if v and (v, alias) not in out:
            out.append((v, alias))
    return tuple(out)

def pred_publisher_matches(journal_pub_norm: str, p_raw: str) -> bool:
    jt = journal_pub_norm.split()
    for v, is_alias in _pred_variants(p_raw):
        if v == journal_pub_norm:
            return True
        tv = v.split()
        if not [t for t in tv if t not in _GENERIC_PUB_TOKENS and len(t) >= 3]:
            continue
        if len(tv) == 1 and len(v) < (4 if is_alias else 5):
            continue
        n = len(tv)
        if any(jt[i:i + n] == tv for i in range(len(jt) - n + 1)):
            return True
    return False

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

_CTX: Dict[str, Any] = {}

def get_db():
    if not DB_PATH.exists() or DB_PATH.stat().st_size < 1024 * 1024:
        ensure_database()
    if not DB_PATH.exists():
        raise HTTPException(status_code=503, detail="Database file missing or corrupt. Check /api/debug.")
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn

def get_context(conn: sqlite3.Connection):
    mtime = DB_PATH.stat().st_mtime
    if _CTX.get("mtime") != mtime:
        cur = conn.cursor()
        years = sorted(r[0] for r in cur.execute("SELECT DISTINCT list_year FROM journal_listings WHERE category IN ('A','A+','B','C')"))
        pred_titles: Dict[str, set] = {}
        for r in cur.execute("SELECT j.title_norm, l.list_year FROM journals j JOIN journal_listings l ON l.journal_id = j.id WHERE l.category = 'PREDATORY_JOURNAL'"):
            pred_titles.setdefault(r[0], set()).add(r[1])

        files = dict(cur.execute("SELECT id, file_path FROM list_files"))
        pp = {(r[0], r[1]): (r[2], r[3], r[4]) for r in cur.execute("SELECT list_year, publisher, file_id, page, n FROM predatory_publishers")}
        sc = {r[0]: (r[1], r[2], r[3]) for r in cur.execute("SELECT issn, source_id, publisher, active FROM scopus_sources")}
        sources = [{"category": c, "source": s, "years": n} for c, s, n in cur.execute("SELECT category, sub_source, COUNT(DISTINCT list_year) FROM journal_listings WHERE category IN ('A','A+','B','C') GROUP BY category, sub_source")]

        _CTX.clear()
        _CTX.update({"mtime": mtime, "years": years, "pred_titles": pred_titles, "files": files, "pp": pp, "scopus": sc, "sources": sources})
    return _CTX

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

def format_journal_payload(j_row: dict, listings: List[dict], ctx: dict, pred_pubs: dict, sub_dt, ref_year: int, windows: dict) -> dict:
    by_year: Dict[int, List[dict]] = {}
    for l in listings:
        by_year.setdefault(l["list_year"], []).append(l)

    title, publisher, issn, eissn, tnorm = j_row["title"], j_row["publisher"], j_row["issn"], j_row["eissn"], j_row["title_norm"]
    exp_years = [int(y) for y in CATALOG.get("expected_years", [])]
    years = sorted(set(exp_years) | set(by_year) | {ref_year}, reverse=True)
    has_lists = set(ctx["years"])

    carry = load_json(OPTIONS_PATH, {}).get("carry_pred_publishers", False)
    k1, k2 = (re.sub(r"[^0-9X]", "", str(v or "").upper()) for v in (issn, eissn))
    sc = ctx["scopus"].get(k1) or ctx["scopus"].get(k2) or ("", "", "")
    pub_names = {normalize_name(publisher)} | ({normalize_name(sc[1])} if sc[1] else set())

    own_pred = any(l["category"] == "PREDATORY_JOURNAL" for l in listings)
    out_years = []
    ref_block = {}

    for y in years:
        ents = by_year.get(y, [])
        found = {}
        for yy in sorted(pred_pubs):
            if yy == y or (carry and yy < y):
                found.update({p: yy for p, _ in pred_pubs[yy] if any(pred_publisher_matches(nm, p) for nm in pub_names if nm)})
        hits = [p if yy == y else f"{p} [{yy}]" for p, yy in found.items()]

        cats = {e["category"] for e in ents}
        best = "A+" if "A+" in cats else "A" if "A" in cats else "B" if "B" in cats else "C" if "C" in cats else "NONE"
        b_ents = [e for e in ents if e["category"] == "B"]

        item = {
            "year": y, "window": windows.get(y, ""), "best": best,
            "sources": sorted({e["sub_source"] for e in ents if e["category"] in ("A", "A+", "B", "C")}),
            "scopus": any(e["is_scopus"] == 1 for e in b_ents),
            "pred_journal": "PREDATORY_JOURNAL" in cats, "pred_publishers": hits,
            "nodata": (not ents) and (y not in has_lists) and not hits,
            "refs": [{"id": e["file_id"], "file": Path(ctx["files"].get(e["file_id"], "")).name, "page": e.get("page"), "n": e.get("n"), "src": e["sub_source"]} for e in ents if e.get("file_id")]
        }

        for name, yy in found.items():
            r_ = ctx["pp"].get((yy, name))
            if r_ and r_[0]:
                item["refs"].append({"id": r_[0], "file": Path(ctx["files"].get(r_[0], "")).name, "page": r_[1], "n": r_[2], "src": f"PREDATORY_PUBLISHER {name} ({yy})"})

        for dom in ("ST", "SHS"):
            info = build_regulatory_note(ents, hits, dom, sub_dt if y == ref_year else None, y)
            st = _STATUS_MAP.get(info["color"], "ok")
            item[dom] = {"status": "nodata" if item["nodata"] else st, "badge": info["badge"]}
            if y == ref_year:
                ref_block[dom] = {**info, "status": item[dom]["status"]}

        out_years.append(item)

    collision = [] if own_pred else sorted(ctx["pred_titles"].get(tnorm, ()), reverse=True)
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
        "links": _journal_links(issn, eissn, title, sc[0]),
        "scopus_pub": sc[1], "scopus_active": sc[2],
    }


# ==============================================================================
# 4. API & WEB ROUTES
# ==============================================================================

@app.get("/api/debug")
def api_debug():
    """Diagnostic endpoint to inspect files and database status on Render."""
    files = {f.name: f"{f.stat().st_size / (1024*1024):.2f} MB" for f in APP_DIR.iterdir() if f.is_file()}
    db_ok = DB_PATH.exists() and DB_PATH.stat().st_size > 5 * 1024 * 1024
    row_count = 0
    if db_ok:
        try:
            conn = sqlite3.connect(DB_PATH)
            row_count = conn.execute("SELECT COUNT(*) FROM journals").fetchone()[0]
            conn.close()
        except Exception as e:
            row_count = f"Error: {e}"

    return {
        "cwd": str(Path.cwd()),
        "app_dir": str(APP_DIR),
        "database_exists": DB_PATH.exists(),
        "database_size_mb": round(DB_PATH.stat().st_size / (1024 * 1024), 2) if DB_PATH.exists() else 0,
        "journals_count": row_count,
        "files_in_app_dir": files
    }

@app.get("/guide", response_class=HTMLResponse)
def guide(lang: str = "fr"):
    """Interactive submission window and eligibility conditions guide."""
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

@app.get("/api/meta")
def api_meta():
    conn = get_db()
    ctx = get_context(conn)
    conn.close()
    return {
        "status": {"is_ready": True, "message": "Database active"},
        "portal_url": CATALOG.get("portal_index_url"),
        "omitted_c_notice": OMITTED_C_NOTICE,
        "windows": CATALOG.get("submission_windows", []),
        "regulatory_dates": CATALOG.get("regulatory_dates", {}),
        "years_with_lists": ctx["years"],
        "sources": ctx["sources"]
    }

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
    conn = get_db()
    ctx = get_context(conn)
    ref_year = win_year or year or (max(ctx["years"]) if ctx["years"] else date.today().year)

    pred_pubs = {}
    for r in conn.execute("SELECT list_year, publisher, publisher_norm FROM predatory_publishers"):
        pred_pubs.setdefault(r["list_year"], []).append((r["publisher"], r["publisher_norm"]))
    windows = {int(w["year"]): w["label"] for w in CATALOG.get("submission_windows", [])}

    where, params = [], []
    if category == "A":
        where.append("l.category IN ('A', 'A+')")
    elif category == "B":
        where.append("l.category = 'B'")
    elif category == "B_SCOPUS":
        where.append("l.category = 'B' AND l.is_scopus = 1")
    elif category == "B_NON_SCOPUS":
        where.append("l.category = 'B' AND l.is_scopus = 0")
    elif category == "C":
        where.append("l.category = 'C'")
    elif category == "PREDATORY":
        where.append("l.category = 'PREDATORY_JOURNAL'")
    if source:
        where.append("l.sub_source = ?")
        params.append(source)

    filter_join = f"JOIN journal_listings l ON l.journal_id = j.id AND ({' AND '.join(where)})" if where else ""
    issn_q = is_partial_or_full_issn(q)

    if issn_q:
        sql = f"SELECT DISTINCT j.* FROM journals j {filter_join} WHERE (j.issn GLOB ? OR j.eissn GLOB ?) LIMIT ?"
        j_rows = conn.execute(sql, [f"{issn_q}*", f"{issn_q}*"] + params + [limit + 1]).fetchall()
    else:
        fts = build_fts_query(q)
        if not fts:
            conn.close()
            return {"results": [], "reference_year": ref_year, "total_groups": 0, "truncated": False}
        sql = f"SELECT DISTINCT j.* FROM journals_fts fts JOIN journals j ON j.id = fts.rowid {filter_join} WHERE journals_fts MATCH ? LIMIT ?"
        j_rows = conn.execute(sql, params + [fts, limit + 1]).fetchall()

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

        for j_row in j_rows:
            res = format_journal_payload(
                dict(j_row), listings_by_jid.get(j_row["id"], []),
                ctx, pred_pubs, sub_dt if win_year == ref_year else None, ref_year, windows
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
    conn = get_db()
    ctx = get_context(conn)
    ref_year = win_year or req.year or (max(ctx["years"]) if ctx["years"] else date.today().year)
    windows = {int(w["year"]): w["label"] for w in CATALOG.get("submission_windows", [])}

    pred_pubs = {}
    for r in conn.execute("SELECT list_year, publisher, publisher_norm FROM predatory_publishers"):
        pred_pubs.setdefault(r["list_year"], []).append((r["publisher"], r["publisher_norm"]))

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

        if not j:
            out.append({"input": item, "found": False})
            continue

        listings = [dict(r) for r in conn.execute("SELECT * FROM journal_listings WHERE journal_id = ?", (j["id"],)).fetchall()]
        pj = format_journal_payload(dict(j), listings, ctx, pred_pubs, sub_dt, ref_year, windows)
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
    mine = set(re.findall(r"\w+", (name or "").lower()))
    out = {"strict": [], "near": [], "ready": True}
    if not nm or not mine:
        return out

    conn = get_db()
    rows = conn.execute("SELECT p.publisher, p.list_year, p.file_id, p.page, p.n, l.file_path FROM predatory_publishers p LEFT JOIN list_files l ON l.id = p.file_id ORDER BY p.list_year DESC").fetchall()
    conn.close()

    for pub, year, fid, page, n, path in rows:
        item = {"publisher": pub, "year": year, "id": fid, "page": page, "n": n, "file": Path(path or "").name}
        if pred_publisher_matches(nm, pub):
            out["strict"].append(item)
            continue
        other = set(re.findall(r"\w+", pub.lower()))
        if other:
            score = len(mine & other) / len(mine | other)
            if score >= 0.6:
                out["near"].append(item)

    out["near"] = out["near"][:40]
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