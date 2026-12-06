"""Saving trials and publications into PostgreSQL (schema: backend/db/schema.sql)."""
import os
from datetime import date
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")


def connect():
    try:
        import psycopg
    except ImportError:
        raise SystemExit('psycopg is not installed. Run:  pip install "psycopg[binary]"')
    database_url = os.getenv("DATABASE_URL")
    if database_url:
        return psycopg.connect(database_url)
    return psycopg.connect(host=os.getenv("PGHOST", "localhost"), port=os.getenv("PGPORT", "5432"),
                           user=os.getenv("PGUSER", "postgres"), password=os.getenv("PGPASSWORD", ""),
                           dbname=os.getenv("PGDATABASE", "regitrace"))


def _d(value):
    return date.fromisoformat(value) if value else None


TRIAL_SQL = """
INSERT INTO trials (nct_id, title, sponsor, sponsor_class, phase, status, research_area, conditions,
                    start_date, primary_completion, completion_date, has_results, results_first_posted,
                    enrollment, why_stopped, last_update_posted, fetched_at)
VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s, now())
ON CONFLICT (nct_id) DO UPDATE SET
    title=EXCLUDED.title, sponsor=EXCLUDED.sponsor, sponsor_class=EXCLUDED.sponsor_class,
    phase=EXCLUDED.phase, status=EXCLUDED.status, research_area=EXCLUDED.research_area,
    conditions=EXCLUDED.conditions, start_date=EXCLUDED.start_date,
    primary_completion=EXCLUDED.primary_completion, completion_date=EXCLUDED.completion_date,
    has_results=EXCLUDED.has_results, results_first_posted=EXCLUDED.results_first_posted,
    enrollment=EXCLUDED.enrollment, why_stopped=EXCLUDED.why_stopped,
    last_update_posted=EXCLUDED.last_update_posted, fetched_at=now()
"""


def save_trial(conn, t):
    """Insert or update one parsed trial with its outcomes, serious adverse events and PMID links."""
    conn.execute(TRIAL_SQL, (
        t["nct_id"], t["title"], t["sponsor"], t["sponsor_class"], t["phase"], t["status"], t["research_area"],
        t["conditions"], _d(t["start_date"]), _d(t["primary_completion"]), _d(t["completion_date"]),
        t["has_results"], _d(t["results_first_posted"]), t["enrollment"], t["why_stopped"],
        _d(t["last_update_posted"])))
    conn.execute("DELETE FROM registered_outcomes WHERE nct_id = %s", (t["nct_id"],))
    conn.execute("DELETE FROM adverse_events WHERE nct_id = %s", (t["nct_id"],))
    with conn.cursor() as cur:
        if t["outcomes"]:
            cur.executemany(
                "INSERT INTO registered_outcomes (nct_id, kind, measure, description, time_frame) VALUES (%s,%s,%s,%s,%s)",
                [(t["nct_id"], o["kind"], o["measure"], o["description"], o["time_frame"]) for o in t["outcomes"]])
        if t["adverse_events"]:
            cur.executemany(
                "INSERT INTO adverse_events (nct_id, term, serious, affected, at_risk) VALUES (%s,%s,%s,%s,%s)",
                [(t["nct_id"], e["term"], e["serious"], e["affected"], e["at_risk"]) for e in t["adverse_events"]])
        for r in t["references"]:
            cur.execute("INSERT INTO publications (pmid) VALUES (%s) ON CONFLICT (pmid) DO NOTHING", (r["pmid"],))
            cur.execute(
                "INSERT INTO trial_publications (nct_id, pmid, link_source, ref_type) VALUES (%s,%s,'registry_reference',%s) "
                "ON CONFLICT (nct_id, pmid) DO UPDATE SET ref_type = COALESCE(EXCLUDED.ref_type, trial_publications.ref_type)",
                (t["nct_id"], r["pmid"], r["type"]))


def save_article(conn, a):
    conn.execute(
        "INSERT INTO publications (pmid, doi, title, journal, pub_year, abstract, fetched_at) "
        "VALUES (%s,%s,%s,%s,%s,%s, now()) ON CONFLICT (pmid) DO UPDATE SET doi=EXCLUDED.doi, "
        "title=EXCLUDED.title, journal=EXCLUDED.journal, pub_year=EXCLUDED.pub_year, "
        "abstract=EXCLUDED.abstract, fetched_at=now()",
        (a["pmid"], a["doi"], a["title"] or "(no title)", a["journal"], a["pub_year"], a["abstract"]))


def link_by_search(conn, nct_id, pmid):
    conn.execute("INSERT INTO trial_publications (nct_id, pmid, link_source) VALUES (%s,%s,'pubmed_search') "
                 "ON CONFLICT (nct_id, pmid) DO NOTHING", (nct_id, pmid))


def counts(conn):
    q = lambda sql: conn.execute(sql).fetchone()[0]
    return {
        "trials": q("SELECT COUNT(*) FROM trials"),
        "registered outcomes": q("SELECT COUNT(*) FROM registered_outcomes"),
        "serious adverse events": q("SELECT COUNT(*) FROM adverse_events"),
        "publications (details fetched)": q("SELECT COUNT(*) FROM publications WHERE title IS NOT NULL"),
        "publications (waiting for details)": q("SELECT COUNT(*) FROM publications WHERE title IS NULL"),
        "links from registry references": q("SELECT COUNT(*) FROM trial_publications WHERE link_source='registry_reference'"),
        "links from PubMed search": q("SELECT COUNT(*) FROM trial_publications WHERE link_source='pubmed_search'"),
        "trials with results posted": q("SELECT COUNT(*) FROM trials WHERE has_results"),
    }
