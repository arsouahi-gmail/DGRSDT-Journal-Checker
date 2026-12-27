# CUN Assistant — DGRSDT Scientific Journals Admissibility Checker

[![FastAPI](https://img.shields.io/badge/FastAPI-0.110+-009688.svg?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com)
[![Python](https://img.shields.io/badge/Python-3.9+-3776AB.svg?logo=python&logoColor=white)](https://www.python.org/)
[![SQLite](https://img.shields.io/badge/SQLite-FTS5-003B57.svg?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

An intelligent, trilingual search engine and regulatory verification assistant for Algerian academic promotion dossiers (**CUN / Habilitation / Thèse de Doctorat**).

It cross-checks journals and publishers against official **DGRSDT lists (2019–2025)** and verifies paper admissibility according to ministerial regulations.

---

## ✨ Key Features

- **⚡ Instant Search:** Normalized lookup by ISSN, e-ISSN, title, or publisher using an optimized SQLite FTS5 search index (over 64,000 unique journals indexed).
- **⚖️ Regulatory Admissibility Engine:**
  - **Sciences & Technologies (ST):** Evaluates if the minimum threshold of **Catégorie B (Scopus)** or superior (**A / A+**) is met (*Note n° 06/DG/DGRSDT/2025*).
  - **Sciences Humaines et Sociales (SHS):** Evaluates eligibility with **Catégorie C** as baseline, plus Category B, A, and A+.
  - **Predatory Disqualification:** Real-time flagging of predatory journals and publishers (*Note n° 374/DGEFS du 16/05/2018*).
- **🛡️ Journal Hijacking / Mirror Website Detector:**
  - Detects suspicious domain signals (free hosting, raw IP addresses, predatory URL patterns).
  - Cross-verifies the user's submission URL against the official registered domain on **OpenAlex**.
- **📊 Live Bibliometrics (OpenAlex Integration):** Fetch live citation counts, 2-year mean citedness, $h$-index, open-access status, and official APC publication fees directly in the UI.
- **📋 Batch Verification:** Check up to 250 ISSNs or titles simultaneously and export results to CSV.
- **⇄ Side-by-Side Comparison:** Compare up to 4 journals with color-coded classification timelines and Print/PDF export.
- **🌐 Trilingual UI:** Full support for **Français**, **English**, and **العربية** (with native RTL layout).

---

## 📂 Project Structure

```text
├── dgrsdt_journals.sqlite  # Compact normalized SQLite database (~50 MB)
├── server.py               # Lightweight FastAPI backend
├── portal_catalog.json     # Submission windows and ministerial regulatory dates
├── link_templates.json     # Configuration for external indices (Scopus, WoS, DOAJ, etc.)
├── requirements.txt        # Minimal production dependencies
├── Procfile                # Deployment entry point (Render / Koyeb)
├── static/
│   └── index.html          # Single-Page Application (SPA) frontend
├── shrink_database.py      # Database reorganization & compaction script
└── LICENSE                 # MIT License