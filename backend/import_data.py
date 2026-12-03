"""RegiTrace data import.   Run from the backend folder (with the venv active).

  python import_data.py count  --condition "breast cancer"
  python import_data.py trials --condition "breast cancer" --max 500            (save to PostgreSQL)
  python import_data.py trials --condition "breast cancer" --max 500 --to jsonl (save to a file, no database needed)
  python import_data.py trials --all --resume                                   (the WHOLE registry; takes hours)
  python import_data.py pubmed --limit 2000                                     (papers for the trials already saved)
  python import_data.py status                                                  (what is in the database)
"""
import argparse
import hashlib
import json
import re
import sys
from pathlib import Path

from services import clinical_trials as ct

ROOT = Path(__file__).resolve().parent.parent
DATA = ROOT / "data"


def chunks(items, n):
    for i in range(0, len(items), n):
        yield items[i:i + n]


# ------------------------------------------------------------------ where trials get saved
class JsonlWriter:
    """One JSON object per line in data/trials_<name>.jsonl (needs no database)."""
    def __init__(self, name):
        DATA.mkdir(exist_ok=True)
        self.path = DATA / f"trials_{re.sub(r'[^a-z0-9]+', '_', name.lower()).strip('_') or 'all'}.jsonl"
        self.file = open(self.path, "a", encoding="utf-8")

    def save_page(self, parsed):
        for t in parsed:
            self.file.write(json.dumps(t, ensure_ascii=False) + "\n")
        self.file.flush()

    def close(self):
        self.file.close()
        print(f"Saved to {self.path}")


class DbWriter:
    def __init__(self):
        import psycopg
        from services import db
        self.db = db
        try:
            self.conn = db.connect()
        except psycopg.OperationalError as e:
            sys.exit(f"Could not connect to PostgreSQL: {e}\nRun 'python init_db.py' first, or use --to jsonl.")

    def save_page(self, parsed):
        for t in parsed:
            self.db.save_trial(self.conn, t)
        self.conn.commit()

    def close(self):
        self.conn.close()


# ------------------------------------------------------------------ trials
def run_count(args):
    n = ct.count_studies(args.condition, args.term, args.status)
    print(f"{n:,} studies match.")


def run_trials(args):
    total = ct.count_studies(args.condition, args.term, args.status)
    target = total if args.all else min(total, args.max)
    print(f"{total:,} studies match. Importing {target:,}.")
    if args.all and not args.yes:
        print("\nThis downloads the whole registry (roughly 10 GB of data, one to several hours).")
        if input("Type YES to continue: ").strip() != "YES":
            return

    key = json.dumps([args.condition, args.term, args.status, args.all, args.to], sort_keys=True)
    ckpt = DATA / f"checkpoint_{hashlib.md5(key.encode()).hexdigest()[:8]}.json"
    token, saved = None, 0
    if args.resume and ckpt.exists():
        state = json.loads(ckpt.read_text())
        token, saved = state["next_token"], state["saved"]
        print(f"Resuming after {saved:,} saved trials.")

    writer = JsonlWriter(args.condition or args.term or "all") if args.to == "jsonl" else DbWriter()
    try:
        page_size = min(ct.MAX_PAGE_SIZE, max(1, target - saved))
        for studies, next_token in ct.iter_pages(args.condition, args.term, args.status, page_size, token):
            studies = studies[: max(0, target - saved)]
            parsed = [ct.parse_study(s) for s in studies if (s.get("protocolSection") or {}).get("identificationModule")]
            writer.save_page(parsed)
            saved += len(parsed)
            DATA.mkdir(exist_ok=True)
            ckpt.write_text(json.dumps({"next_token": next_token, "saved": saved}))
            print(f"  saved {saved:,} / {target:,} ({saved / max(target, 1):.1%})")
            if saved >= target or not next_token:
                break
    finally:
        writer.close()
    ckpt.unlink(missing_ok=True)
    print("Done. Next: python import_data.py pubmed")


# ------------------------------------------------------------------ PubMed
def run_pubmed(args):
    from services import db, pubmed
    conn = db.connect()

    # A. details for papers listed in the registry records
    todo = [r[0] for r in conn.execute(
        "SELECT pmid FROM publications WHERE title IS NULL ORDER BY pmid LIMIT %s", (args.limit,))]
    print(f"A. Fetching details for {len(todo):,} papers listed in registry records...")
    got = set()
    for batch in chunks(todo, 200):
        for a in pubmed.fetch_articles(batch):
            db.save_article(conn, a)
            got.add(a["pmid"])
        conn.commit()
        print(f"   {len(got):,} / {len(todo):,}")
    missing = [p for p in todo if p not in got]
    if missing:
        conn.execute("UPDATE publications SET title = '[not found in PubMed]' WHERE pmid = ANY(%s)", (missing,))
        conn.commit()

    # B. search PubMed by NCT number for trials without a results paper in their registry record
    nct_todo = [r[0] for r in conn.execute(
        "SELECT nct_id FROM trials t WHERE pubmed_checked_at IS NULL AND NOT EXISTS ("
        "SELECT 1 FROM trial_publications tp WHERE tp.nct_id = t.nct_id AND tp.ref_type IN ('RESULT','DERIVED')) "
        "ORDER BY nct_id LIMIT %s", (args.limit,))]
    print(f"B. Searching PubMed for {len(nct_todo):,} trials...")
    linked = 0
    for i, batch in enumerate(chunks(nct_todo, 40), 1):
        for nct, articles in pubmed.find_articles_for_trials(batch).items():
            for a in articles:
                db.save_article(conn, a)
                db.link_by_search(conn, nct, a["pmid"])
                linked += 1
        conn.execute("UPDATE trials SET pubmed_checked_at = now() WHERE nct_id = ANY(%s)", (batch,))
        conn.commit()
        print(f"   checked {min(i * 40, len(nct_todo)):,} / {len(nct_todo):,} trials, {linked:,} links found")
    print("Done.")


def run_status(args):
    from services import db
    for label, n in db.counts(db.connect()).items():
        print(f"  {label:<38} {n:>10,}")


def main():
    p = argparse.ArgumentParser(description="RegiTrace data import")
    sub = p.add_subparsers(dest="cmd", required=True)
    for name in ("count", "trials"):
        s = sub.add_parser(name)
        s.add_argument("--condition"); s.add_argument("--term"); s.add_argument("--status", help="e.g. COMPLETED")
        if name == "trials":
            s.add_argument("--max", type=int, default=200, help="how many trials (default 200)")
            s.add_argument("--all", action="store_true", help="the whole matching set, no limit")
            s.add_argument("--to", choices=["db", "jsonl"], default="db")
            s.add_argument("--resume", action="store_true", help="continue an interrupted import")
            s.add_argument("--yes", action="store_true", help="skip the confirmation for --all")
    s = sub.add_parser("pubmed"); s.add_argument("--limit", type=int, default=500)
    sub.add_parser("status")
    args = p.parse_args()
    {"count": run_count, "trials": run_trials, "pubmed": run_pubmed, "status": run_status}[args.cmd](args)


if __name__ == "__main__":
    main()
