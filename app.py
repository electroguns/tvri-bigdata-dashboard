"""
==============================================================================
LPP TVRI - PRESENTATION OUTPUT VIEWER & EXECUTIVE INSIGHT DASHBOARD
==============================================================================
Aplikasi Presentasi Berbasis Streamlit (Tanpa Menampilkan Kode Program)
Menyediakan Antarmuka Layaknya IDE yang Fokus Menampilkan Output Saja:
- 01 · Exploratory Data Analysis (Output 01_exploration.ipynb)
- 02 · PySpark Transform & Storage (Output 02_pyspark_transform.ipynb)
- 03 · ETL Validation & Charts (Output 03_etl_validation.ipynb)
- 04 · Deep Dive & 5-Tier Analytics (Output 04_deep_dive_analytics.ipynb)
- Insight Dashboard Interaktif (Program 04 Plotly Explorer)
==============================================================================
"""

import os
import re
import html
import json
import base64
from datetime import datetime

import numpy as np
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go


# ==============================================================================
# 1. KONFIGURASI HALAMAN & DESIGN SYSTEM
# ==============================================================================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_CAPTURED_DATE = "21 November 2026"
DATA_COVERAGE_RANGE = "14 Sep 2018 – 21 Nov 2026"

st.set_page_config(
    page_title="LPP TVRI | Presentation Output Viewer",
    page_icon="📺",
    layout="wide",
    initial_sidebar_state="expanded",
)

CUSTOM_CSS = """
<style>
@import url('https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@300;400;500;600;700;800&family=JetBrains+Mono:wght@400;500;600;700&display=swap');

/* Sembunyikan chrome default Streamlit agar bersih saat presentasi */
header[data-testid="stHeader"], footer, #MainMenu, [data-testid="stToolbar"], [data-testid="stDecoration"] {
    visibility: hidden !important;
    height: 0px !important;
    margin: 0px !important;
    padding: 0px !important;
}

html, body, [data-testid="stAppViewContainer"], .main {
    font-family: 'Plus Jakarta Sans', -apple-system, sans-serif !important;
    background-color: #0b0f19 !important;
    color: #e2e8f0 !important;
}

.block-container {
    padding-top: 1.4rem !important;
    padding-bottom: 2.5rem !important;
    padding-left: 2rem !important;
    padding-right: 2rem !important;
    max-width: 1440px !important;
}

/* Sidebar Explorer Styling (Mirip Panel Navigasi IDE) */
section[data-testid="stSidebar"] {
    background-color: #0e1320 !important;
    border-right: 1px solid #1e293b !important;
}
section[data-testid="stSidebar"] [data-testid="stMarkdownContainer"] p {
    color: #94a3b8 !important;
    font-size: 0.86rem !important;
}

/* Styling Radio Button Navigasi agar terlihat seperti Tab IDE */
section[data-testid="stSidebar"] div[role="radiogroup"] > label {
    background: #111827 !important;
    border: 1px solid #1e293b !important;
    border-radius: 10px !important;
    padding: 10px 12px !important;
    margin-bottom: 6px !important;
    transition: all 0.18s ease !important;
    cursor: pointer !important;
}
section[data-testid="stSidebar"] div[role="radiogroup"] > label:hover {
    border-color: #3b82f6 !important;
    background: #172033 !important;
}
section[data-testid="stSidebar"] div[role="radiogroup"] > label[data-checked="true"],
section[data-testid="stSidebar"] div[role="radiogroup"] > label:has(input:checked) {
    background: linear-gradient(90deg, rgba(37, 99, 235, 0.24) 0%, rgba(30, 58, 138, 0.16) 100%) !important;
    border-color: #3b82f6 !important;
}
section[data-testid="stSidebar"] div[role="radiogroup"] > label p {
    color: #e2e8f0 !important;
    font-weight: 600 !important;
    font-size: 0.85rem !important;
}

/* Header Banner */
.top-navbar {
    display: flex;
    justify-content: space-between;
    align-items: center;
    flex-wrap: wrap;
    gap: 12px;
    background: linear-gradient(90deg, #111827 0%, #172033 100%);
    border: 1px solid #1f293d;
    border-radius: 14px;
    padding: 18px 24px;
    margin-bottom: 18px;
    box-shadow: 0 4px 20px rgba(0, 0, 0, 0.35);
}
.brand-title {
    font-size: 1.4rem;
    font-weight: 800;
    color: #ffffff;
    letter-spacing: -0.02em;
    margin: 0;
    display: flex;
    align-items: center;
    gap: 10px;
}
.brand-desc {
    color: #94a3b8;
    font-size: 0.86rem;
    margin: 4px 0 0 0;
    line-height: 1.45;
}

/* Status Pill */
.status-pill {
    background: rgba(16, 185, 129, 0.12);
    color: #34d399;
    border: 1px solid rgba(16, 185, 129, 0.3);
    padding: 5px 12px;
    border-radius: 999px;
    font-size: 0.74rem;
    font-weight: 700;
    letter-spacing: 0.04em;
    display: inline-flex;
    align-items: center;
    gap: 6px;
}
.status-dot {
    width: 7px;
    height: 7px;
    background-color: #10b981;
    border-radius: 50%;
    box-shadow: 0 0 8px #10b981;
}

/* Container Card Streamlit (st.container(border=True)) */
div[data-testid="stVerticalBlockBorderWrapper"] {
    background-color: #111827 !important;
    border: 1px solid #1e293b !important;
    border-radius: 12px !important;
    padding: 8px 12px !important;
    margin-bottom: 14px !important;
    box-shadow: 0 4px 16px rgba(0, 0, 0, 0.22) !important;
}

/* Step Header Badge */
.step-badge {
    display: inline-block;
    font-family: 'JetBrains Mono', monospace;
    font-size: 0.72rem;
    font-weight: 700;
    color: #60a5fa;
    background: rgba(59, 130, 246, 0.12);
    border: 1px solid rgba(59, 130, 246, 0.3);
    padding: 2px 9px;
    border-radius: 6px;
    margin-bottom: 6px;
    letter-spacing: 0.04em;
}

/* Terminal / Stream Output Block (Ideal untuk ASCII Table PySpark & Logs) */
.terminal-box {
    background-color: #070b13;
    border: 1px solid #1e293b;
    border-radius: 10px;
    overflow: hidden;
    margin: 8px 0 10px 0;
}
.terminal-header {
    background-color: #0e1525;
    border-bottom: 1px solid #1e293b;
    padding: 5px 12px;
    font-family: 'JetBrains Mono', monospace;
    font-size: 0.7rem;
    font-weight: 600;
    color: #64748b;
    letter-spacing: 0.06em;
    display: flex;
    justify-content: space-between;
}
.terminal-pre {
    margin: 0 !important;
    padding: 12px 14px !important;
    font-family: 'JetBrains Mono', monospace !important;
    font-size: 0.81rem !important;
    line-height: 1.5 !important;
    color: #cbd5e1 !important;
    overflow-x: auto !important;
    white-space: pre !important;
    background: transparent !important;
    border: none !important;
}

/* Section Heading & Key-Value Table untuk Output Rapi */
.out-heading {
    font-size: 0.92rem;
    font-weight: 700;
    color: #93c5fd;
    margin: 12px 0 8px 0;
    padding-bottom: 5px;
    border-bottom: 1px solid #1e293b;
    letter-spacing: 0.01em;
}
.out-sublabel {
    font-size: 0.84rem;
    font-weight: 600;
    color: #cbd5e1;
    margin: 10px 0 6px 0;
}
.meta-pills {
    display: flex;
    flex-wrap: wrap;
    gap: 8px;
    margin: 6px 0 10px 0;
}
.meta-pill {
    background: #0f172a;
    border: 1px solid #1e293b;
    border-radius: 7px;
    padding: 4px 10px;
    font-size: 0.78rem;
    color: #cbd5e1;
    font-family: 'JetBrains Mono', monospace;
}
.meta-pill b {
    color: #60a5fa;
}
.kv-table {
    width: 100%;
    border-collapse: collapse;
    margin: 6px 0 12px 0;
    border: 1px solid #1e293b;
    border-radius: 10px;
    overflow: hidden;
    background-color: #0b1120;
    font-size: 0.85rem;
}
.kv-table td {
    padding: 8px 14px;
    border-bottom: 1px solid #1e293b;
}
.kv-table tr:last-child td {
    border-bottom: none;
}
.kv-table td.kv-key {
    color: #94a3b8;
    font-weight: 600;
    width: 38%;
    background-color: #0f172a;
    border-right: 1px solid #1e293b;
}
.kv-table td.kv-val {
    color: #f1f5f9;
    font-family: 'JetBrains Mono', monospace;
    font-weight: 600;
}
.out-banner {
    padding: 9px 14px;
    border-radius: 9px;
    font-size: 0.84rem;
    line-height: 1.5;
    margin: 6px 0 8px 0;
    border: 1px solid;
}
.out-banner-ok {
    background: rgba(16, 185, 129, 0.10);
    border-color: rgba(16, 185, 129, 0.35);
    color: #a7f3d0;
}
.out-banner-info {
    background: rgba(56, 189, 248, 0.09);
    border-color: rgba(56, 189, 248, 0.32);
    color: #bae6fd;
}
.out-banner-warn {
    background: rgba(245, 158, 11, 0.10);
    border-color: rgba(245, 158, 11, 0.35);
    color: #fde68a;
}
.audit-item {
    background: #0b1120;
    border: 1px solid #1e293b;
    border-radius: 9px;
    padding: 10px 14px;
    margin: 6px 0;
}
.audit-title {
    font-weight: 700;
    font-size: 0.86rem;
    color: #e2e8f0;
    margin-bottom: 4px;
}
.pass-badge {
    display: inline-block;
    background: rgba(16, 185, 129, 0.16);
    color: #34d399;
    border: 1px solid rgba(16, 185, 129, 0.4);
    font-family: 'JetBrains Mono', monospace;
    font-size: 0.72rem;
    font-weight: 700;
    padding: 1px 8px;
    border-radius: 5px;
    margin-right: 6px;
}

/* Tabel Pandas HTML di Mode Gelap */
.nb-table-wrap {
    overflow-x: auto;
    margin: 8px 0 12px 0;
    border: 1px solid #1e293b;
    border-radius: 10px;
    background-color: #0b1120;
}
.nb-table-wrap table.dataframe {
    width: 100%;
    border-collapse: collapse;
    font-size: 0.84rem;
    color: #e2e8f0;
    margin: 0;
}
.nb-table-wrap table.dataframe thead th {
    background-color: #162033 !important;
    color: #93c5fd !important;
    font-weight: 700 !important;
    text-align: left !important;
    padding: 9px 12px !important;
    border-bottom: 1px solid #2a3952 !important;
    border-top: none !important;
    border-left: none !important;
    border-right: 1px solid #1e293b !important;
}
.nb-table-wrap table.dataframe tbody th {
    background-color: #0f172a !important;
    color: #94a3b8 !important;
    font-weight: 600 !important;
    padding: 8px 12px !important;
    border-bottom: 1px solid #1e293b !important;
    border-right: 1px solid #1e293b !important;
    text-align: left !important;
}
.nb-table-wrap table.dataframe tbody td {
    padding: 8px 12px !important;
    border-bottom: 1px solid #1e293b !important;
    border-right: 1px solid #1e293b !important;
    color: #e2e8f0 !important;
}
.nb-table-wrap table.dataframe tbody tr:nth-child(even) td {
    background-color: #0e1628 !important;
}
.nb-table-wrap table.dataframe tbody tr:hover td {
    background-color: #17253e !important;
}

/* KPI Card Grid */
.kpi-wrapper {
    background: linear-gradient(145deg, #131b2e 0%, #0d1322 100%);
    border: 1px solid #1e293b;
    border-radius: 12px;
    padding: 18px 20px;
    box-shadow: 0 4px 14px rgba(0, 0, 0, 0.28);
    position: relative;
    overflow: hidden;
    height: 100%;
}
.kpi-wrapper::before {
    content: '';
    position: absolute;
    top: 0;
    left: 0;
    right: 0;
    height: 3px;
    background: linear-gradient(90deg, #3b82f6, #60a5fa);
}
.kpi-label {
    font-size: 0.76rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.08em;
    color: #94a3b8;
    margin-bottom: 8px;
    display: flex;
    align-items: center;
    justify-content: space-between;
}
.kpi-val {
    font-family: 'JetBrains Mono', monospace;
    font-size: 1.85rem;
    font-weight: 700;
    color: #ffffff;
    letter-spacing: -0.03em;
    line-height: 1.1;
    margin-bottom: 6px;
}
.kpi-badge {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    font-size: 0.75rem;
    font-weight: 600;
    padding: 2px 8px;
    border-radius: 6px;
    background: rgba(56, 189, 248, 0.12);
    color: #38bdf8;
    border: 1px solid rgba(56, 189, 248, 0.25);
}

/* Content Card */
.content-card {
    background-color: #111827;
    border: 1px solid #1f2937;
    border-radius: 12px;
    padding: 20px 22px;
    margin-bottom: 20px;
    box-shadow: 0 4px 16px rgba(0, 0, 0, 0.2);
}

/* Custom Tabs */
div[data-baseweb="tab-list"] {
    background-color: #0e1320 !important;
    padding: 6px !important;
    border-radius: 12px !important;
    border: 1px solid #1e293b !important;
    gap: 6px !important;
    margin-bottom: 20px !important;
}
button[data-baseweb="tab"] {
    background-color: transparent !important;
    color: #94a3b8 !important;
    border-radius: 8px !important;
    padding: 8px 18px !important;
    font-weight: 600 !important;
    font-size: 0.86rem !important;
    border: none !important;
    transition: all 0.2s ease-in-out !important;
}
button[data-baseweb="tab"][aria-selected="true"] {
    background-color: #2563eb !important;
    color: #ffffff !important;
    box-shadow: 0 2px 10px rgba(37, 99, 235, 0.4) !important;
}

/* Callout Box */
.callout-box {
    background: #0f172a;
    border-left: 3px solid #38bdf8;
    padding: 10px 16px;
    border-radius: 0 8px 8px 0;
    font-size: 0.84rem;
    color: #cbd5e1;
    margin-top: 12px;
}

/* Show / Hide Code Expander Styling */
div[data-testid="stExpander"] {
    background-color: #0b1120 !important;
    border: 1px solid #1e293b !important;
    border-radius: 8px !important;
    margin-top: 6px !important;
}
div[data-testid="stExpander"] summary p {
    font-size: 0.82rem !important;
    font-weight: 600 !important;
    color: #94a3b8 !important;
}
div[data-testid="stExpander"] summary:hover p {
    color: #60a5fa !important;
}
</style>
"""
st.markdown(CUSTOM_CSS, unsafe_allow_html=True)


# ==============================================================================
# 2. DEFINISI HALAMAN PRESENTASI & LOADER NOTEBOOK
# ==============================================================================
PAGES = [
    "🎬 00 · Cover Presentasi",
    "📄 01 · Exploratory Data Analysis",
    "⚡ 02 · PySpark Transform & Storage",
    "✅ 03 · ETL Validation & Charts",
    "🔬 04 · Deep Dive & 5-Tier Analytics",
    "📊 Dashboard Insight Interaktif",
]

NOTEBOOK_MAP = {
    "📄 01 · Exploratory Data Analysis": {
        "file": "01_exploration.ipynb",
        "short": "Module 01 · EDA & Data Quality",
        "title": "01. Exploratory Data Analysis & Data Quality Profiling",
        "desc": "Hasil audit kualitas data mentah, penanganan nilai kosong, penghapusan duplikasi tautan, serta ekspor dataset bersih (3.735 artikel)."
    },
    "⚡ 02 · PySpark Transform & Storage": {
        "file": "02_pyspark_transform.ipynb",
        "short": "Module 02 · PySpark ETL",
        "title": "02. PySpark Data Transformation & Storage Pipeline",
        "desc": "Hasil pemrosesan terdistribusi Apache Spark, feature engineering, agregasi multi-dimensi, dan penyimpanan Apache Parquet / MongoDB Atlas."
    },
    "✅ 03 · ETL Validation & Charts": {
        "file": "03_etl_validation.ipynb",
        "short": "Module 03 · Audit & Charts",
        "title": "03. ETL Validation, Storage Benchmarking, & Business Insights",
        "desc": "Audit integritas pasca-ETL, uji efisiensi penyimpanan Parquet vs JSON, serta 5 visualisasi bisnis utama portal LPP TVRI."
    },
    "🔬 04 · Deep Dive & 5-Tier Analytics": {
        "file": "04_deep_dive_analytics.ipynb",
        "short": "Module 04 · Deep Dive",
        "title": "04. Analisis Mendalam: Dispersi Kuartil, Outlier, & 5-Tier Framework",
        "desc": "Perhitungan Five-Number Summary, batas Tukey, dekonstruksi bias 3-kategori, Dual-Track management, dan heatmap 5-Tier."
    },
}


def set_active_page(target_page: str):
    """Callback aman untuk mengubah halaman aktif pada navigasi presentasi."""
    st.session_state.page_selector = target_page


@st.cache_data(show_spinner=False)
def load_notebook_json(nb_path: str, file_mtime: float):
    """Membaca file .ipynb berdasarkan waktu modifikasi terakhirnya."""
    with open(nb_path, "r", encoding="utf-8") as f:
        return json.load(f)


def _render_kv_table(pairs):
    """Merender daftar pasangan (key, value) menjadi tabel HTML 2 kolom yang rapi."""
    rows_html = "".join(
        f'<tr><td class="kv-key">{html.escape(k)}</td><td class="kv-val">{html.escape(v)}</td></tr>'
        for k, v in pairs
    )
    return f'<table class="kv-table"><tbody>{rows_html}</tbody></table>'


def _render_html_table(headers, rows, caption=None):
    """Merender tabel terstruktur menggunakan gaya .nb-table-wrap."""
    ths = "".join(f"<th>{html.escape(h)}</th>" for h in headers)
    trs = ""
    for row in rows:
        tds = "".join(f"<td>{html.escape(c)}</td>" for c in row)
        trs += f"<tr>{tds}</tr>"
    cap = f'<div style="padding:6px 12px; font-size:0.76rem; color:#64748b; border-top:1px solid #1e293b;">{html.escape(caption)}</div>' if caption else ""
    return (
        f'<div class="nb-table-wrap">'
        f'<table class="dataframe"><thead><tr>{ths}</tr></thead><tbody>{trs}</tbody></table>'
        f'{cap}</div>'
    )


def format_stream_to_html(text: str) -> str:
    """Mengonversi output stream (df.info, tabel Spark, key-value, status) menjadi HTML terstruktur."""
    lines = text.replace("\r\n", "\n").splitlines()
    n = len(lines)
    i = 0
    parts = []
    plain_buf = []

    def flush_plain():
        if plain_buf:
            joined = "\n".join(plain_buf).strip("\n")
            if joined:
                parts.append(
                    f'<div class="terminal-box">'
                    f'<pre class="terminal-pre">{html.escape(joined)}</pre>'
                    f'</div>'
                )
            plain_buf.clear()

    kv_re = re.compile(r"^\s*(?:-\s+)?([A-Za-z0-9 ()%/.,_-]{2,70}?)\s*:\s+(.+?)\s*$")

    while i < n:
        line = lines[i]
        s = line.strip()

        if not s:
            if plain_buf:
                plain_buf.append("")
            i += 1
            continue

        # 1. Heading === ... ===
        m_head = re.match(r"^===\s*(.+?)\s*===$", s)
        if m_head:
            flush_plain()
            parts.append(f'<div class="out-heading">🔹 {html.escape(m_head.group(1))}</div>')
            i += 1
            continue

        # 2. pandas df.info() block
        if s.startswith("<class 'pandas."):
            flush_plain()
            pills = []
            col_rows = []
            i += 1
            while i < n:
                cur = lines[i].strip()
                if cur.startswith("RangeIndex:") or cur.startswith("Index:"):
                    pills.append(f'<span class="meta-pill"><b>Entri:</b> {html.escape(cur.split(":", 1)[1].strip())}</span>')
                elif cur.startswith("Data columns"):
                    m_tot = re.search(r"total\s+(\d+)\s+columns", cur)
                    if m_tot:
                        pills.append(f'<span class="meta-pill"><b>Total Kolom:</b> {m_tot.group(1)}</span>')
                elif cur.startswith("dtypes:"):
                    pills.append(f'<span class="meta-pill"><b>Tipe:</b> {html.escape(cur.split(":", 1)[1].strip())}</span>')
                elif cur.startswith("memory usage:"):
                    pills.append(f'<span class="meta-pill"><b>Memori:</b> {html.escape(cur.split(":", 1)[1].strip())}</span>')
                    i += 1
                    break
                else:
                    m_col = re.match(r"^\s*(\d+)\s+(.+?)\s+(\d+\s+non-null)\s+(\S+)\s*$", lines[i])
                    if m_col:
                        col_rows.append([m_col.group(1), m_col.group(2).strip(), m_col.group(3), m_col.group(4)])
                i += 1
            if pills:
                parts.append(f'<div class="meta-pills">{"".join(pills)}</div>')
            if col_rows:
                parts.append(_render_html_table(["#", "Nama Kolom", "Non-Null Count", "Tipe Data"], col_rows))
            continue

        # 3. PySpark printSchema() block
        if s == "root" and i + 1 < n and lines[i + 1].lstrip().startswith("|--"):
            flush_plain()
            schema_rows = []
            i += 1
            idx_col = 1
            while i < n and lines[i].lstrip().startswith("|--"):
                m_sc = re.match(r"^\s*\|--\s+([^:]+):\s+([^(]+?)\s*\(nullable\s*=\s*(true|false)\)\s*$", lines[i])
                if m_sc:
                    schema_rows.append([str(idx_col), m_sc.group(1).strip(), m_sc.group(2).strip(), m_sc.group(3)])
                    idx_col += 1
                i += 1
            if schema_rows:
                parts.append(_render_html_table(["No", "Nama Kolom", "Tipe Data Spark", "Nullable"], schema_rows))
            continue

        # 4. PySpark ASCII Table (+---+---+)
        if re.match(r"^\+[-+]+\+$", s) and i + 1 < n and lines[i + 1].strip().startswith("|"):
            flush_plain()
            i += 1
            headers = [c.strip() for c in lines[i].strip().strip("|").split("|")]
            i += 1
            if i < n and re.match(r"^\+[-+]+\+$", lines[i].strip()):
                i += 1
            table_rows = []
            while i < n:
                cur = lines[i].strip()
                if re.match(r"^\+[-+]+\+$", cur):
                    i += 1
                    break
                if cur.startswith("|"):
                    row_cells = [c.strip() for c in cur.strip("|").split("|")]
                    table_rows.append(row_cells)
                i += 1
            caption = None
            if i < n and lines[i].strip().startswith("only showing top"):
                caption = lines[i].strip()
                i += 1
            parts.append(_render_html_table(headers, table_rows, caption=caption))
            continue

        # 5. Audit numbered blocks (e.g. "1. Validasi ...")
        if re.match(r"^\d+\.\s+Validasi\s+", s):
            flush_plain()
            audit_title = s
            audit_lines = []
            i += 1
            while i < n and lines[i].strip() and not re.match(r"^\d+\.\s+Validasi\s+", lines[i].strip()):
                audit_lines.append(lines[i].strip())
                i += 1
            sub_html = ""
            for al in audit_lines:
                if "[STATUS: PASS]" in al:
                    msg = al.replace("->", "").replace("[STATUS: PASS]", "").strip()
                    sub_html += f'<div style="margin-top:4px;"><span class="pass-badge">PASS</span><span style="color:#a7f3d0; font-size:0.83rem;">{html.escape(msg)}</span></div>'
                else:
                    sub_html += f'<div style="color:#94a3b8; font-size:0.82rem; margin-left:4px;">{html.escape(al)}</div>'
            parts.append(f'<div class="audit-item"><div class="audit-title">{html.escape(audit_title)}</div>{sub_html}</div>')
            continue

        # 6. Status Banners ([SUKSES], [INFO], [STATUS], [FALLBACK], [INTEGRASI...], [STORAGE...])
        m_tag = re.match(r"^\[(SUKSES|INFO DATABASE|INFO|STATUS|FALLBACK|INTEGRASI [A-Z]+|STORAGE [A-Z]+)\]\s*(.*)$", s)
        if m_tag:
            flush_plain()
            tag, msg = m_tag.group(1), m_tag.group(2)
            cls = "out-banner-ok" if tag == "SUKSES" else ("out-banner-warn" if tag in ("FALLBACK", "INFO DATABASE") else "out-banner-info")
            body_lines = [f"<b>[{html.escape(tag)}]</b> {html.escape(msg)}"]
            i += 1
            # Kumpulkan sub-baris berindentasi atau lanjutan terkait (misal "  1. ...", "  - ...")
            sub_kv = []
            while i < n and lines[i].strip() and not re.match(r"^\[(SUKSES|INFO|STATUS|FALLBACK|INTEGRASI|STORAGE|===)", lines[i].strip()):
                sub_s = lines[i].strip()
                if lines[i].startswith("  ") and ":" in sub_s and not sub_s.startswith("http"):
                    k_part, v_part = sub_s.split(":", 1)
                    sub_kv.append((k_part.lstrip("- ").strip(), v_part.strip()))
                    i += 1
                elif lines[i].startswith("  "):
                    body_lines.append(html.escape(sub_s))
                    i += 1
                else:
                    break
            parts.append(f'<div class="out-banner {cls}">{"<br/>".join(body_lines)}</div>')
            if sub_kv:
                parts.append(_render_kv_table(sub_kv))
            continue

        # 7. Key-Value pairs block (minimal 2 baris berurutan atau diawali "- ")
        m_kv = kv_re.match(line)
        if m_kv and not s.startswith("http") and not s.startswith("<"):
            kv_list = []
            j = i
            while j < n:
                mj = kv_re.match(lines[j])
                if mj and not lines[j].strip().startswith("http") and not lines[j].strip().startswith("<"):
                    kv_list.append((mj.group(1).strip(), mj.group(2).strip()))
                    j += 1
                else:
                    break
            if len(kv_list) >= 1:
                flush_plain()
                parts.append(_render_kv_table(kv_list))
                i = j
                continue

        # 8. Sub-judul sebelum tabel/data (misal "5 Baris Pertama ...", "Ringkasan Nilai Kunci:")
        if s.endswith(":") and len(s) <= 80 and not s.startswith("http"):
            flush_plain()
            parts.append(f'<div class="out-sublabel">📌 {html.escape(s)}</div>')
            i += 1
            continue

        plain_buf.append(line)
        i += 1

    flush_plain()
    return "".join(parts)


def render_single_output(out: dict, show_errors: bool = True):
    """Merender satu blok output Jupyter ke tampilan Streamlit yang rapi."""
    otype = out.get("output_type", "")

    if otype == "stream":
        text = "".join(out.get("text", [])).strip("\r\n")
        if text:
            rendered_html = format_stream_to_html(text)
            if rendered_html:
                st.html(rendered_html)

    elif otype in ("display_data", "execute_result"):
        data = out.get("data", {})
        if "image/png" in data:
            img_b64 = data["image/png"]
            if isinstance(img_b64, list):
                img_b64 = "".join(img_b64)
            img_bytes = base64.b64decode(img_b64)
            st.image(img_bytes, use_container_width=True)
        elif "image/jpeg" in data:
            img_b64 = data["image/jpeg"]
            if isinstance(img_b64, list):
                img_b64 = "".join(img_b64)
            img_bytes = base64.b64decode(img_b64)
            st.image(img_bytes, use_container_width=True)
        elif "text/html" in data:
            raw_html = "".join(data["text/html"])
            clean_html = re.sub(r"<style[^>]*>.*?</style>", "", raw_html, flags=re.DOTALL | re.IGNORECASE)
            clean_html = re.sub(r"<script[^>]*>.*?</script>", "", clean_html, flags=re.DOTALL | re.IGNORECASE)
            st.html(f'<div class="nb-table-wrap">{clean_html}</div>')
        elif "text/plain" in data:
            plain = "".join(data["text/plain"]).strip("\r\n")
            if plain and not plain.startswith("<Figure size"):
                st.html(format_stream_to_html(plain))

    elif otype == "error" and show_errors:
        ename = out.get("ename", "Error")
        evalue = out.get("evalue", "")
        st.error(f"**{ename}**: {evalue}\n\nJalankan `.\\\\start.ps1` di terminal untuk memperbarui output notebook.")


def render_nav_controls(current_page: str, key_prefix: str):
    """Menampilkan tombol navigasi cepat Sebelumnya / Berikutnya layaknya slide presentasi."""
    idx = PAGES.index(current_page)
    c_prev, c_mid, c_next = st.columns([1.2, 3.6, 1.2])

    with c_prev:
        if idx > 0:
            prev_page = PAGES[idx - 1]
            st.button(
                "⬅️ Modul Sebelumnya",
                key=f"{key_prefix}_prev",
                use_container_width=True,
                on_click=set_active_page,
                args=(prev_page,),
            )

    with c_mid:
        st.markdown(
            f"<div style='text-align:center; padding-top:6px; font-size:0.82rem; color:#64748b;'>"
            f"Slide Presentasi <b>{idx + 1}</b> dari <b>{len(PAGES)}</b> &nbsp;•&nbsp; "
            f"<span style='color:#93c5fd;'>{current_page}</span></div>",
            unsafe_allow_html=True,
        )

    with c_next:
        if idx < len(PAGES) - 1:
            next_page = PAGES[idx + 1]
            st.button(
                "Modul Berikutnya ➡️",
                key=f"{key_prefix}_next",
                use_container_width=True,
                on_click=set_active_page,
                args=(next_page,),
            )


def set_slide_index(state_key: str, new_idx: int):
    """Callback aman untuk berpindah slide di dalam modul PowerPoint."""
    st.session_state[state_key] = new_idx


def _extract_step_title(step: dict, idx_num: int) -> str:
    """Mengambil judul singkat slide dari heading Markdown pertama."""
    md = step.get("markdown", "") or ""
    for line in md.splitlines():
        s = line.strip()
        if s.startswith("#"):
            return s.lstrip("#").strip()
    return f"Langkah {idx_num:02d}" if step.get("source") is not None else "Ringkasan & Rekomendasi"


def render_cover_slide():
    """Merender Slide 0 (Cover Presentasi PowerPoint)."""
    st.markdown(
        f"""
        <div style="background: linear-gradient(135deg, #0f172a 0%, #172554 55%, #0b0f19 100%);
                    border: 1px solid #1e3a8a; border-radius: 18px; padding: 42px 38px;
                    box-shadow: 0 12px 36px rgba(0, 0, 0, 0.45); margin-bottom: 20px;">
            <div style="display:inline-block; background:rgba(56, 189, 248, 0.14); color:#38bdf8;
                        border:1px solid rgba(56, 189, 248, 0.35); border-radius:999px;
                        padding:5px 14px; font-size:0.78rem; font-weight:700; letter-spacing:0.06em; margin-bottom:16px;">
                📺 UJIAN AKHIR SEMESTER · BIG DATA ANALYTICS
            </div>
            <h1 style="font-size:2.35rem; font-weight:800; color:#ffffff; margin:0 0 12px 0; line-height:1.18;">
                Analisis Big Data Portal Berita LPP TVRI
            </h1>
            <p style="font-size:1.02rem; color:#cbd5e1; max-width:860px; line-height:1.6; margin:0 0 26px 0;">
                End-to-End Data Pipeline: Eksplorasi &amp; Audit Kualitas Data, Transformasi Terdistribusi Apache PySpark,
                Penyimpanan Kolumnar Apache Parquet &amp; MongoDB Atlas, Validasi Integritas, hingga Kerangka Kerja <b>5-Tier Statistical Engagement</b>.
            </p>
            <div style="display:grid; grid-template-columns:repeat(auto-fit, minmax(190px, 1fr)); gap:14px; margin-bottom:24px;">
                <div class="kpi-wrapper">
                    <div class="kpi-label"><span>Data Terkurasi</span><span>📰</span></div>
                    <div class="kpi-val">3,735</div>
                    <div class="kpi-badge">Artikel Unik Bersih</div>
                </div>
                <div class="kpi-wrapper">
                    <div class="kpi-label"><span>Total Pembaca</span><span>👁️</span></div>
                    <div class="kpi-val">145.71M</div>
                    <div class="kpi-badge">Akumulasi Views</div>
                </div>
                <div class="kpi-wrapper">
                    <div class="kpi-label"><span>Data Diambil</span><span>📅</span></div>
                    <div class="kpi-val" style="font-size:1.35rem;">{DATA_CAPTURED_DATE}</div>
                    <div class="kpi-badge">{DATA_COVERAGE_RANGE}</div>
                </div>
                <div class="kpi-wrapper">
                    <div class="kpi-label"><span>Arsitektur</span><span>⚡</span></div>
                    <div class="kpi-val" style="font-size:1.35rem;">PySpark + Parquet</div>
                    <div class="kpi-badge">Hemat 63% Storage</div>
                </div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    c1, c2, c3 = st.columns([2, 1.5, 2])
    with c2:
        st.button(
            "🎬 Mulai Presentasi (Ke Modul 01) ▶",
            use_container_width=True,
            type="primary",
            on_click=set_active_page,
            args=(PAGES[1],),
        )


def render_notebook_output_page(page_key: str, show_code: bool = False, ppt_mode: bool = True):
    """Merender halaman output murni dari file .ipynb terpilih dalam mode Slide PowerPoint atau Gulir."""
    meta = NOTEBOOK_MAP[page_key]
    nb_path = os.path.join(BASE_DIR, meta["file"])

    if not os.path.exists(nb_path):
        st.error(f"File `{meta['file']}` tidak ditemukan di direktori proyek.")
        return

    mtime = os.path.getmtime(nb_path)
    last_run_str = datetime.fromtimestamp(mtime).strftime("%d %b %Y, %H:%M:%S")
    nb = load_notebook_json(nb_path, mtime)
    cells = nb.get("cells", [])

    code_cells = [c for c in cells if c.get("cell_type") == "code"]
    out_count = sum(1 for c in code_cells if len(c.get("outputs", [])) > 0)
    err_count = sum(
        1
        for c in code_cells
        if any(o.get("output_type") == "error" for o in c.get("outputs", []))
    )

    # Top Banner
    pill_color = "#34d399" if err_count == 0 and out_count == len(code_cells) else "#fbbf24"
    pill_text = f"OUTPUT SIAP ({out_count}/{len(code_cells)} SEL)" if err_count == 0 else f"TERDAPAT {err_count} ERROR"
    st.markdown(
        f"""
        <div class="top-navbar">
            <div>
                <h2 class="brand-title"><span>📺</span> {html.escape(meta['title'])}</h2>
                <p class="brand-desc">{html.escape(meta['desc'])}</p>
                <p class="brand-desc" style="font-size:0.76rem; color:#64748b; margin-top:6px;">
                    Sumber: <code>{meta['file']}</code> &nbsp;|&nbsp; 📅 Data Diambil: <b>{DATA_CAPTURED_DATE}</b> &nbsp;|&nbsp; Cakupan Berita: <b>{DATA_COVERAGE_RANGE}</b>
                </p>
            </div>
            <div>
                <div class="status-pill" style="color:{pill_color}; border-color:{pill_color}55;">
                    <span class="status-dot" style="background-color:{pill_color}; box-shadow:0 0 8px {pill_color};"></span>
                    <span>{pill_text}</span>
                </div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    render_nav_controls(page_key, key_prefix="top")
    st.markdown("<div style='height:8px;'></div>", unsafe_allow_html=True)

    # Kelompokkan cell ke dalam kartu langkah (Markdown header + Output Code cell)
    steps = []
    current_md = []
    # Lewati cell 0 jika itu judul utama (sudah ditampilkan di banner)
    start_idx = 1 if cells and cells[0].get("cell_type") == "markdown" else 0

    for cell in cells[start_idx:]:
        ctype = cell.get("cell_type")
        src = "".join(cell.get("source", []))
        if ctype == "markdown":
            if src.strip():
                current_md.append(src)
        elif ctype == "code":
            steps.append({
                "markdown": "\n\n".join(current_md),
                "source": src,
                "outputs": cell.get("outputs", []),
                "exec_count": cell.get("execution_count"),
            })
            current_md = []

    # Jika ada markdown penutup di akhir notebook (mis. Kesimpulan / Temuan Manajerial)
    if current_md:
        steps.append({
            "markdown": "\n\n".join(current_md),
            "source": None,
            "outputs": [],
            "exec_count": None,
        })

    if out_count == 0:
        st.warning(
            f"Notebook `{nb_path}` belum memiliki output tersimpan. "
            "Jalankan `.\\\\start.ps1` di PowerShell untuk mengeksekusi seluruh notebook dan menyimpan outputnya."
        )

    def _render_step_card(step_idx: int, step: dict):
        with st.container(border=True):
            if step["source"] is not None:
                badge_lbl = f"SLIDE {step_idx:02d}"
                if step["exec_count"]:
                    badge_lbl += f" · IN [{step['exec_count']}]"
                st.markdown(f'<span class="step-badge">{badge_lbl}</span>', unsafe_allow_html=True)
            else:
                st.markdown('<span class="step-badge">RINGKASAN & REKOMENDASI</span>', unsafe_allow_html=True)

            if step["markdown"]:
                st.markdown(step["markdown"])

            outputs = step["outputs"]
            if step["source"] is not None:
                if outputs:
                    for out in outputs:
                        render_single_output(out)
                else:
                    st.info("Sel ini belum menghasilkan output tersimpan.")

                if step["source"].strip():
                    with st.expander("💻 Show / Hide Kode Program", expanded=show_code):
                        st.code(step["source"], language="python")

    if ppt_mode and len(steps) > 0:
        slide_key = f"slide_idx_{page_key}"
        if slide_key not in st.session_state:
            st.session_state[slide_key] = 0
        cur_s = max(0, min(st.session_state[slide_key], len(steps) - 1))
        st.session_state[slide_key] = cur_s

        # Progress Bar ala PowerPoint
        st.progress((cur_s + 1) / len(steps))

        # Kontrol Slide: Sebelumnya | Dropdown Pilih Slide | Berikutnya
        slide_labels = [f"Slide {i + 1}/{len(steps)}: {_extract_step_title(st_item, i + 1)}" for i, st_item in enumerate(steps)]
        col_sp, col_sm, col_sn = st.columns([1.15, 3.7, 1.15])
        with col_sp:
            if cur_s > 0:
                st.button("◀ Slide Sebelumnya", key=f"{slide_key}_prev", use_container_width=True, on_click=set_slide_index, args=(slide_key, cur_s - 1))
            else:
                p_idx = PAGES.index(page_key)
                if p_idx > 0:
                    st.button("⏮ Modul Sebelumnya", key=f"{slide_key}_prev_mod", use_container_width=True, on_click=set_active_page, args=(PAGES[p_idx - 1],))

        with col_sm:
            chosen = st.selectbox(
                "Pilih Slide:",
                options=list(range(len(steps))),
                index=cur_s,
                format_func=lambda i: slide_labels[i],
                key=f"{slide_key}_select",
                label_visibility="collapsed",
            )
            if chosen != cur_s:
                st.session_state[slide_key] = chosen
                st.rerun()

        with col_sn:
            if cur_s < len(steps) - 1:
                st.button("Slide Berikutnya ▶", key=f"{slide_key}_next", use_container_width=True, on_click=set_slide_index, args=(slide_key, cur_s + 1))
            else:
                p_idx = PAGES.index(page_key)
                if p_idx < len(PAGES) - 1:
                    st.button("Modul Berikutnya ⏭", key=f"{slide_key}_next_mod", use_container_width=True, on_click=set_active_page, args=(PAGES[p_idx + 1],))

        # Render 1 Slide Fokus di Layar
        _render_step_card(cur_s + 1, steps[cur_s])

        # Footer Slide ala PowerPoint
        st.markdown(
            f"<div style='display:flex; justify-content:space-between; font-size:0.78rem; color:#64748b; padding:4px 4px 10px 4px;'>"
            f"<span>📺 {html.escape(meta['short'])}</span>"
            f"<span>Slide <b>{cur_s + 1}</b> dari <b>{len(steps)}</b> &nbsp;|&nbsp; 📅 Data terakhir diambil: <b>{DATA_CAPTURED_DATE}</b></span>"
            f"</div>",
            unsafe_allow_html=True,
        )
    else:
        # Mode Gulir Penuh
        for step_idx, step in enumerate(steps, start=1):
            _render_step_card(step_idx, step)

    st.markdown("<div style='height:8px;'></div>", unsafe_allow_html=True)
    render_nav_controls(page_key, key_prefix="bottom")


# ==============================================================================
# 3. PEMUATAN DATA ACUAN PROGRAM 04 (UNTUK DASHBOARD INSIGHT INTERAKTIF)
# ==============================================================================
@st.cache_data(show_spinner=False)
def load_insight_data():
    """Memuat data hasil transformasi dan menyiapkan fitur 5-Tier analitis."""
    parquet_path = os.path.join(BASE_DIR, "tvri_transformed.parquet")
    json_path = os.path.join(BASE_DIR, "cleaned_tvri_news.json")
    raw_path = os.path.join(BASE_DIR, "konversi_tvri_all_pages_news.json")

    if os.path.exists(parquet_path):
        df = pd.read_parquet(parquet_path)
    elif os.path.exists(json_path):
        df = pd.read_json(json_path)
    elif os.path.exists(raw_path):
        with open(raw_path, "r", encoding="utf-8") as f:
            df = pd.DataFrame(json.load(f))
    else:
        raise FileNotFoundError("Dataset analitis tidak ditemukan.")

    df["views"] = pd.to_numeric(df["views"], errors="coerce").fillna(0).astype(int)

    if "tanggal_tayang" in df.columns:
        df["tanggal_tayang"] = pd.to_datetime(df["tanggal_tayang"], errors="coerce")
    elif "date" in df.columns:
        df["tanggal_tayang"] = pd.to_datetime(df["date"], errors="coerce")

    df = df.dropna(subset=["tanggal_tayang"]).copy()
    df["tahun"] = df["tanggal_tayang"].dt.year

    q1 = float(df["views"].quantile(0.25))
    q2 = float(df["views"].median())
    q3 = float(df["views"].quantile(0.75))
    iqr = q3 - q1
    upper_whisker = float(q3 + 1.5 * iqr)

    def classify_5_tier(v):
        if v <= 500:
            return "1. Baseline (< 500)"
        elif v <= 4100:
            return "2. Rendah Organik (501 - 4.1k)"
        elif v <= 28300:
            return "3. Menengah Sehat (4.1k - 28.3k)"
        elif v <= 100000:
            return "4. Tinggi Unggulan (28.3k - 100k)"
        else:
            return "5. Megaviral / Champion (> 100k)"

    df["engagement_5_tier"] = df["views"].apply(classify_5_tier)
    df["is_outlier"] = df["views"] > upper_whisker
    df["status_anomali"] = np.where(df["is_outlier"], "Champion Outlier", "Reguler Inlier")

    stats = {
        "min": int(df["views"].min()),
        "q1": q1,
        "median": q2,
        "mean": float(df["views"].mean()),
        "q3": q3,
        "max": int(df["views"].max()),
        "iqr": iqr,
        "upper_whisker": upper_whisker,
        "outlier_count": int(df["is_outlier"].sum()),
        "outlier_pct": float(df["is_outlier"].mean() * 100),
        "total_records": len(df),
        "total_views": int(df["views"].sum()),
    }

    return df, stats


# ==============================================================================
# 4. SIDEBAR EXPLORER (NAVIGASI LAYAKNYA IDE, FOKUS OUTPUT)
# ==============================================================================
if "page_selector" not in st.session_state:
    st.session_state.page_selector = PAGES[0]

with st.sidebar:
    st.markdown(
        """
        <div style="display:flex; align-items:center; gap:12px; padding:6px 0 14px 0; border-bottom:1px solid #1e293b;">
            <div style="font-size:1.85rem; background:#1e293b; padding:6px 10px; border-radius:10px;">📺</div>
            <div>
                <h3 style="margin:0; font-size:1.1rem; font-weight:800; color:#ffffff;">LPP TVRI</h3>
                <span style="font-size:0.72rem; color:#38bdf8; font-weight:700; letter-spacing:0.05em;">PRESENTATION EXPLORER</span>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    st.markdown("<div style='height:10px;'></div>", unsafe_allow_html=True)
    st.markdown("#### 🗂️ Explorer Modul Output")

    active_page = st.radio(
        "Pilih Halaman Presentasi:",
        options=PAGES,
        key="page_selector",
        label_visibility="collapsed",
    )

    st.markdown("---")
    st.markdown("#### ⚙️ Opsi Kode & Tampilan")
    show_code_toggle = st.toggle(
        "Show Semua Kode (Default: Hide)",
        value=False,
        help="Secara default kode disembunyikan (Hide). Klik 'Show / Hide Kode Program' pada tiap langkah atau aktifkan opsi ini untuk membuka semua."
    )

    st.markdown(
        f"""
        <div style="background:#0b1120; border:1px solid #1e293b; border-radius:8px; padding:8px 10px; margin-top:10px; font-size:0.76rem; color:#94a3b8; line-height:1.45;">
            📅 <b style="color:#e2e8f0;">Data Terakhir Diambil:</b> {DATA_CAPTURED_DATE}<br/>
            🗓️ <b style="color:#e2e8f0;">Rentang Berita:</b> {DATA_COVERAGE_RANGE}
        </div>
        """,
        unsafe_allow_html=True,
    )

    if active_page in NOTEBOOK_MAP:
        ppt_mode_toggle = st.toggle(
            "Mode Slide PowerPoint",
            value=True,
            help="Tampilkan 1 slide per layar layaknya PowerPoint Presentation. Matikan untuk menggulir semua langkah sekaligus."
        )
        if st.button("🔄 Muat Ulang Output Terbaru", use_container_width=True):
            st.cache_data.clear()
            st.rerun()
        st.caption(
            "💡 **Tips Presentasi:**\n"
            "Output dibaca langsung dari hasil eksekusi terakhir `.ipynb` (via `start.ps1`). Kode tersembunyi otomatis dan dapat dibuka per langkah bila ditanya penguji."
        )


# ==============================================================================
# 5. ROUTING HALAMAN AKTIF
# ==============================================================================
if active_page == PAGES[0]:
    render_cover_slide()

elif active_page in NOTEBOOK_MAP:
    render_notebook_output_page(active_page, show_code=show_code_toggle, ppt_mode=ppt_mode_toggle)

else:
    # HALAMAN 5: DASHBOARD INSIGHT INTERAKTIF (PROGRAM 04)
    df_master, stats = load_insight_data()

    with st.sidebar:
        st.markdown("---")
        st.markdown("#### 🎯 Filter Eksplorasi Data")

        all_categories = sorted(df_master["category"].unique())
        selected_categories = st.multiselect(
            "Kategori Kanal Berita:",
            options=all_categories,
            default=all_categories,
        )
        if not selected_categories:
            selected_categories = all_categories

        tier_options = [
            "1. Baseline (< 500)",
            "2. Rendah Organik (501 - 4.1k)",
            "3. Menengah Sehat (4.1k - 28.3k)",
            "4. Tinggi Unggulan (28.3k - 100k)",
            "5. Megaviral / Champion (> 100k)",
        ]
        selected_tiers = st.multiselect(
            "Tingkat Engagement (5-Tier):",
            options=tier_options,
            default=tier_options,
        )
        if not selected_tiers:
            selected_tiers = tier_options

        selected_track = st.radio(
            "Track Analisis Populasi:",
            ["Seluruh Populasi (Gabungan)", "Hanya Konten Reguler (Inliers)", "Hanya Champion Magnet (Outliers)"],
            index=0,
        )

        search_query = st.text_input("🔍 Cari Judul Artikel:", "", placeholder="Ketik kata kunci...")
        st.caption("Sumber: `tvri_transformed.parquet`")

    # Filter Data
    df_filtered = df_master[
        (df_master["category"].isin(selected_categories))
        & (df_master["engagement_5_tier"].isin(selected_tiers))
    ].copy()

    if selected_track == "Hanya Konten Reguler (Inliers)":
        df_filtered = df_filtered[~df_filtered["is_outlier"]]
    elif selected_track == "Hanya Champion Magnet (Outliers)":
        df_filtered = df_filtered[df_filtered["is_outlier"]]

    if search_query.strip():
        df_filtered = df_filtered[df_filtered["title"].str.contains(search_query.strip(), case=False, na=False, regex=False)]

    # Top Navbar
    min_dt_str = df_master["tanggal_tayang"].min().strftime("%d %b %Y")
    max_dt_str = df_master["tanggal_tayang"].max().strftime("%d %b %Y")
    st.markdown(
        f"""
        <div class="top-navbar">
            <div>
                <h2 class="brand-title">
                    <span>📊</span> Dashboard Insight Interaktif Berita LPP TVRI (Program 04)
                </h2>
                <p class="brand-desc">
                    Kajian Ilmiah Dispersi Penayangan, Dekonstruksi Bias 3-Kategori, dan Kerangka Kerja 5-Tier Engagement
                </p>
                <p class="brand-desc" style="font-size:0.76rem; color:#64748b; margin-top:6px;">
                    📅 Data Terakhir Diambil: <b>{DATA_CAPTURED_DATE}</b> &nbsp;|&nbsp; Cakupan Berita: <b>{min_dt_str} – {max_dt_str}</b>
                </p>
            </div>
            <div>
                <div class="status-pill">
                    <span class="status-dot"></span>
                    <span>INTERACTIVE INSIGHTS</span>
                </div>
            </div>
        </div>
        """,
        unsafe_allow_html=True,
    )

    render_nav_controls(active_page, key_prefix="dash_top")
    st.markdown("<div style='height:10px;'></div>", unsafe_allow_html=True)

    # KPI Cards
    n_art = len(df_filtered)
    tot_v = int(df_filtered["views"].sum()) if n_art > 0 else 0
    avg_v = int(df_filtered["views"].mean()) if n_art > 0 else 0
    med_v = int(df_filtered["views"].median()) if n_art > 0 else 0
    n_out = int(df_filtered["is_outlier"].sum()) if n_art > 0 else 0
    v_out = int(df_filtered[df_filtered["is_outlier"]]["views"].sum()) if n_art > 0 else 0
    pct_v_out = (v_out / tot_v * 100) if tot_v > 0 else 0

    col_k1, col_k2, col_k3, col_k4, col_k5 = st.columns(5)

    with col_k1:
        st.markdown(
            f"""
            <div class="kpi-wrapper">
                <div class="kpi-label"><span>Total Artikel</span><span>📰</span></div>
                <div class="kpi-val">{n_art:,}</div>
                <div class="kpi-badge">Dari {len(df_master):,} artikel</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col_k2:
        st.markdown(
            f"""
            <div class="kpi-wrapper">
                <div class="kpi-label"><span>Akumulasi Views</span><span>👁️</span></div>
                <div class="kpi-val">{tot_v/1e6:.2f}M</div>
                <div class="kpi-badge">{tot_v:,} pembaca</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col_k3:
        st.markdown(
            f"""
            <div class="kpi-wrapper">
                <div class="kpi-label"><span>Median (Q2) Organik</span><span>⚖️</span></div>
                <div class="kpi-val">{med_v:,}</div>
                <div class="kpi-badge">Titik tengah stabil</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col_k4:
        st.markdown(
            f"""
            <div class="kpi-wrapper">
                <div class="kpi-label"><span>Rata-Rata (Mean)</span><span>📈</span></div>
                <div class="kpi-val">{avg_v:,}</div>
                <div class="kpi-badge">Terdistorsi outlier</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    with col_k5:
        st.markdown(
            f"""
            <div class="kpi-wrapper">
                <div class="kpi-label"><span>Pangsa Outlier</span><span>🚀</span></div>
                <div class="kpi-val">{pct_v_out:.1f}%</div>
                <div class="kpi-badge">{n_out} artikel champion</div>
            </div>
            """,
            unsafe_allow_html=True,
        )

    st.markdown("<div style='height:16px;'></div>", unsafe_allow_html=True)

    PLOT_CONFIG = dict(displayModeBar=True, displaylogo=False, modeBarButtonsToRemove=["lasso2d", "select2d"])
    PLOT_THEME = dict(
        paper_bgcolor="#111827",
        plot_bgcolor="#111827",
        font=dict(family="Plus Jakarta Sans, sans-serif", color="#e2e8f0", size=12),
        margin=dict(t=35, b=35, l=45, r=30),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1),
    )

    tab1, tab2, tab3, tab4, tab5 = st.tabs([
        "🔬 Dispersi Kuartil & Anatomi Outlier",
        "⚖️ Komparasi 3-Tier vs 5-Tier (Solusi Bias)",
        "🎯 Kerangka Kerja Dual-Track",
        "🗺️ Heatmap & Treemap Kategori",
        "📋 Penjelajah Data & Artikel Terpopuler",
    ])

    with tab1:
        st.markdown(
            """
            <div class="content-card">
                <h4 style="margin:0 0 6px 0; color:#f8fafc; font-size:1.1rem;">
                    🔬 Parameter Five-Number Summary & Analisis Dispersi
                </h4>
                <p style="margin:0 0 12px 0; font-size:0.85rem; color:#94a3b8; line-height:1.5;">
                    Data views berita digital TVRI memiliki distribusi kemiringan kanan ekstrem (<i>extreme right-skewed</i>). Nilai tengah sejati <b>Median berada di 5.216 views</b>, sedangkan <b>Rata-rata (Mean) mencapai 39.012 views</b> (terdistorsi <b>+647,9%</b> oleh artikel viral anomali).
                </p>
            </div>
            """,
            unsafe_allow_html=True,
        )

        col_q1, col_q2, col_q3, col_q4, col_q5 = st.columns(5)
        with col_q1:
            st.metric("Kuartil 1 (Q1)", f"{stats['q1']:,.0f}", "25% artikel awal")
        with col_q2:
            st.metric("Median (Q2)", f"{stats['median']:,.0f}", "Titik tengah stabil")
        with col_q3:
            st.metric("Kuartil 3 (Q3)", f"{stats['q3']:,.0f}", "75% batas atas organik")
        with col_q4:
            st.metric("Rentang IQR", f"{stats['iqr']:,.0f}", "Q3 - Q1")
        with col_q5:
            st.metric("Batas Atas Tukey", f"{stats['upper_whisker']:,.0f}", "Ambang Outlier (1.5x IQR)")

        col_t1_l, col_t1_r = st.columns([1.5, 1.2])
        with col_t1_l:
            st.markdown("##### 📦 Boxplot Sebaran Views per Kategori (Skala Logaritmik)")
            if len(df_filtered) > 0:
                fig_box = px.box(
                    df_filtered,
                    x="category",
                    y="views",
                    color="category",
                    log_y=True,
                    points="outliers",
                    color_discrete_sequence=px.colors.qualitative.Safe,
                    labels={"views": "Views (Log Scale)", "category": "Kanal Berita"},
                )
                fig_box.add_hline(
                    y=stats["upper_whisker"],
                    line_dash="dot",
                    line_color="#ef4444",
                    annotation_text=f"Batas Tukey: {int(stats['upper_whisker']):,}",
                )
                fig_box.update_layout(**PLOT_THEME, showlegend=False, height=360)
                st.plotly_chart(fig_box, use_container_width=True, config=PLOT_CONFIG)

        with col_t1_r:
            st.markdown("##### 📊 Kurva Pareto 80/20: Konsentrasi Audiens")
            df_p = df_filtered.sort_values("views", ascending=False).reset_index(drop=True)
            if len(df_p) > 0 and df_p["views"].sum() > 0:
                df_p["pct_art"] = (df_p.index + 1) / len(df_p) * 100
                df_p["pct_v"] = (df_p["views"].cumsum() / df_p["views"].sum()) * 100

                fig_p = go.Figure()
                fig_p.add_trace(
                    go.Scatter(
                        x=df_p["pct_art"],
                        y=df_p["pct_v"],
                        mode="lines",
                        name="Kurva TVRI",
                        line=dict(color="#f59e0b", width=3.5),
                    )
                )
                fig_p.add_trace(
                    go.Scatter(
                        x=[0, 100],
                        y=[0, 100],
                        mode="lines",
                        name="Garis Kesetaraan (45°)",
                        line=dict(color="#64748b", dash="dash"),
                    )
                )
                fig_p.add_hline(y=80, line_dash="dot", line_color="#ef4444", annotation_text="Target 80% Views")
                fig_p.update_layout(
                    **PLOT_THEME,
                    xaxis=dict(title="% Kumulatif Artikel", range=[0, 100], gridcolor="#1f2937"),
                    yaxis=dict(title="% Kumulatif Views", range=[0, 102], gridcolor="#1f2937"),
                    height=360,
                )
                st.plotly_chart(fig_p, use_container_width=True, config=PLOT_CONFIG)

    with tab2:
        st.markdown(
            """
            <div class="content-card">
                <h4 style="margin:0 0 6px 0; color:#f8fafc; font-size:1.1rem;">
                    ⚖️ Dekonstruksi Masalah Bias Skema 3-Kategori (Legacy)
                </h4>
                <p style="margin:0; font-size:0.85rem; color:#94a3b8; line-height:1.5;">
                    Pada skema lama, pembagian kategori dilakukan secara arbitrer: <i>Rendah</i> (&lt; 1.000), <i>Sedang</i> (1.000–10.000), dan <i>Tinggi</i> (&gt; 10.000). 
                    Hasilnya sangat bias karena <b>41,8% data menumpuk di kategori 'Tinggi'</b>, dan menyamaratakan artikel 12.000 views dengan artikel megaviral 1.500.000 views.
                </p>
            </div>
            """,
            unsafe_allow_html=True,
        )

        col_c1, col_c2 = st.columns(2)
        with col_c1:
            st.markdown("##### ⚠️ Skema 3-Kategori Lama (Terjadi Penumpukan Bias)")
            if "tingkat_engagement" in df_filtered.columns and len(df_filtered) > 0:
                c3 = df_filtered["tingkat_engagement"].value_counts().reindex(["Rendah", "Sedang", "Tinggi"]).fillna(0)
                df_c3 = pd.DataFrame(
                    {"Kategori": c3.index, "Jumlah": c3.values, "Persen": (c3.values / len(df_filtered) * 100).round(1)}
                )
                fig_3 = px.bar(
                    df_c3,
                    x="Kategori",
                    y="Jumlah",
                    text="Persen",
                    color="Kategori",
                    color_discrete_sequence=["#93c5fd", "#3b82f6", "#1d4ed8"],
                )
                fig_3.update_traces(texttemplate="%{y:,} (%{text}%)", textposition="outside")
                fig_3.update_layout(**PLOT_THEME, height=340, showlegend=False)
                st.plotly_chart(fig_3, use_container_width=True, config=PLOT_CONFIG)

        with col_c2:
            st.markdown("##### ✅ Skema 5-Tier Baru (Berbasis Distribusi Statistik)")
            if len(df_filtered) > 0:
                c5 = df_filtered["engagement_5_tier"].value_counts().sort_index()
                df_c5 = pd.DataFrame(
                    {"Tier": c5.index, "Jumlah": c5.values, "Persen": (c5.values / len(df_filtered) * 100).round(1)}
                )
                fig_5 = px.bar(
                    df_c5,
                    x="Tier",
                    y="Jumlah",
                    text="Persen",
                    color="Tier",
                    color_discrete_sequence=["#e2e8f0", "#93c5fd", "#3b82f6", "#1d4ed8", "#f59e0b"],
                )
                fig_5.update_traces(texttemplate="%{y:,} (%{text}%)", textposition="outside")
                fig_5.update_layout(**PLOT_THEME, height=340, showlegend=False)
                st.plotly_chart(fig_5, use_container_width=True, config=PLOT_CONFIG)

        st.markdown(
            """
            <div class="callout-box">
                💡 <b>Keunggulan 5-Tier:</b> Menghilangkan distorsi penumpukan kategori 'Tinggi', membedakan konten performa stabil (4.1k - 28.3k) dari artikel megaviral (> 100k), serta memberikan acuan target redaksi yang jauh lebih realistis.
            </div>
            """,
            unsafe_allow_html=True,
        )

    with tab3:
        st.markdown(
            """
            <div class="content-card">
                <h4 style="margin:0 0 6px 0; color:#f8fafc; font-size:1.1rem;">
                    🎯 Pendekatan Dual-Track: Mengapa Outlier Tidak Boleh Dihapus?
                </h4>
                <p style="margin:0; font-size:0.85rem; color:#94a3b8; line-height:1.5;">
                    Menghapus outlier penayangan jutaan pembaca adalah kesalahan fatal karena angka tersebut adalah prestasi nyata portal TVRI. Solusi profesional adalah menerapkan <b>Dual-Track Framework</b>:
                </p>
            </div>
            """,
            unsafe_allow_html=True,
        )

        df_inl = df_filtered[~df_filtered["is_outlier"]]
        df_out = df_filtered[df_filtered["is_outlier"]]

        dual_tab = pd.DataFrame([
            {
                "Track Analisis": "Track 1: Konten Reguler (Inliers)",
                "Jumlah Artikel": f"{len(df_inl):,} ({len(df_inl)/len(df_filtered)*100:.1f}%)" if len(df_filtered) > 0 else "0",
                "Total Views": f"{df_inl['views'].sum():,}",
                "Rata-rata Views": f"{df_inl['views'].mean():,.1f}" if len(df_inl) > 0 else "0",
                "Median Views": f"{df_inl['views'].median():,.1f}" if len(df_inl) > 0 else "0",
                "Fungsi Manajerial": "Evaluasi kinerja konsistensi redaksi harian (Baseline performa organik).",
            },
            {
                "Track Analisis": "Track 2: Champion Magnet (Outliers)",
                "Jumlah Artikel": f"{len(df_out):,} ({len(df_out)/len(df_filtered)*100:.1f}%)" if len(df_filtered) > 0 else "0",
                "Total Views": f"{df_out['views'].sum():,}",
                "Rata-rata Views": f"{df_out['views'].mean():,.1f}" if len(df_out) > 0 else "0",
                "Median Views": f"{df_out['views'].median():,.1f}" if len(df_out) > 0 else "0",
                "Fungsi Manajerial": "Studi kasus viralitas (Event akbar, breaking news, momen nasional, & algoritma SEO).",
            },
            {
                "Track Analisis": "Track Gabungan: Total Populasi",
                "Jumlah Artikel": f"{len(df_filtered):,} (100.0%)",
                "Total Views": f"{df_filtered['views'].sum():,}",
                "Rata-rata Views": f"{df_filtered['views'].mean():,.1f}" if len(df_filtered) > 0 else "0",
                "Median Views": f"{df_filtered['views'].median():,.1f}" if len(df_filtered) > 0 else "0",
                "Fungsi Manajerial": "Laporan akumulasi total pembaca publikasi portal LPP TVRI.",
            },
        ])
        st.dataframe(dual_tab, hide_index=True, use_container_width=True)

        st.markdown("<div style='height:12px;'></div>", unsafe_allow_html=True)
        st.markdown("##### 💥 Rasio Ketergantungan Outlier per Kategori Berita")

        if len(df_filtered) > 0:
            outlier_share = (
                df_filtered.groupby("category")
                .apply(
                    lambda g: pd.Series(
                        {
                            "views_outlier": g[g["is_outlier"]]["views"].sum(),
                            "views_total": g["views"].sum(),
                            "pct_outlier": (g[g["is_outlier"]]["views"].sum() / g["views"].sum() * 100)
                            if g["views"].sum() > 0
                            else 0,
                        }
                    )
                )
                .reset_index()
                .sort_values("pct_outlier", ascending=True)
            )

            fig_out = px.bar(
                outlier_share,
                x="pct_outlier",
                y="category",
                orientation="h",
                color="pct_outlier",
                color_continuous_scale="Reds",
                labels={"pct_outlier": "% Views Disumbang Outlier", "category": "Kanal"},
            )
            fig_out.update_traces(texttemplate="%{x:.1f}%", textposition="outside")
            fig_out.update_layout(**PLOT_THEME, coloraxis_showscale=False, yaxis=dict(title=""), height=320)
            st.plotly_chart(fig_out, use_container_width=True, config=PLOT_CONFIG)

    with tab4:
        st.markdown("##### 🗺️ Peta Panas (Heatmap): Distribusi Persentase 5-Tier per Kategori")
        if len(df_filtered) > 0:
            c_cross = pd.crosstab(df_filtered["category"], df_filtered["engagement_5_tier"], normalize="index") * 100
            fig_heat = px.imshow(
                c_cross,
                text_auto=".1f",
                aspect="auto",
                color_continuous_scale="YlGnBu",
                labels=dict(x="Tier Keterlibatan", y="Kanal Berita", color="% Artikel"),
            )
            fig_heat.update_layout(**PLOT_THEME, height=340)
            st.plotly_chart(fig_heat, use_container_width=True, config=PLOT_CONFIG)

            st.markdown("##### 🌳 Treemap Hirarki Konten: Kategori ➔ 5-Tier Engagement")
            fig_tree = px.treemap(
                df_filtered,
                path=["category", "engagement_5_tier"],
                values="views",
                color="views",
                color_continuous_scale="Tealgrn",
            )
            fig_tree.update_layout(**PLOT_THEME, height=360)
            st.plotly_chart(fig_tree, use_container_width=True, config=PLOT_CONFIG)

    with tab5:
        st.markdown("##### 🏆 Peringkat Top 15 Berita Paling Viral di Portal TVRI")
        if len(df_filtered) > 0:
            top15 = df_filtered.nlargest(15, "views")[
                ["title", "category", "tanggal_tayang", "views", "engagement_5_tier", "link"]
            ].copy()
            top15["tanggal_tayang"] = top15["tanggal_tayang"].dt.strftime("%d %b %Y")

            fig_tbar = px.bar(
                top15.sort_values("views", ascending=True),
                x="views",
                y="title",
                orientation="h",
                color="category",
                labels={"views": "Jumlah Views", "title": "Judul Artikel"},
            )
            fig_tbar.update_layout(**PLOT_THEME, yaxis=dict(autorange="reversed"), height=460)
            st.plotly_chart(fig_tbar, use_container_width=True, config=PLOT_CONFIG)

        st.markdown("##### 📋 Penjelajah Dataset Lengkap (Tabel Interaktif)")
        cols_show = ["title", "category", "tanggal_tayang", "views", "engagement_5_tier", "status_anomali", "link"]
        cols_exist = [c for c in cols_show if c in df_filtered.columns]
        df_table = df_filtered[cols_exist].copy()
        if "tanggal_tayang" in df_table.columns:
            df_table["tanggal_tayang"] = df_table["tanggal_tayang"].dt.strftime("%Y-%m-%d")

        st.dataframe(
            df_table,
            use_container_width=True,
            hide_index=True,
            column_config={
                "title": st.column_config.TextColumn("Judul Berita", width="large"),
                "category": st.column_config.TextColumn("Kanal", width="small"),
                "tanggal_tayang": st.column_config.TextColumn("Tanggal Terbit", width="small"),
                "views": st.column_config.NumberColumn("Views", format="%d", width="small"),
                "engagement_5_tier": st.column_config.TextColumn("5-Tier Engagement", width="medium"),
                "status_anomali": st.column_config.TextColumn("Status", width="small"),
                "link": st.column_config.LinkColumn("Tautan Web", display_text="Buka Berita ↗"),
            },
        )

        csv_data = df_table.to_csv(index=False).encode("utf-8")
        st.download_button(
            label="📥 Unduh Data Terfilter (.CSV)",
            data=csv_data,
            file_name=f"tvri_insight_04_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv",
            mime="text/csv",
        )

    st.markdown("<div style='height:10px;'></div>", unsafe_allow_html=True)
    with st.expander("💻 Show / Hide Kode Sumber Dashboard (app.py)", expanded=show_code_toggle):
        with open(__file__, "r", encoding="utf-8") as f_src:
            st.code(f_src.read(), language="python")

    st.markdown("<div style='height:8px;'></div>", unsafe_allow_html=True)
    render_nav_controls(active_page, key_prefix="dash_bottom")
