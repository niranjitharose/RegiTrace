import os, json
import psycopg, requests
from dotenv import load_dotenv
load_dotenv()
conn = psycopg.connect(os.getenv("DATABASE_URL"), autocommit=True)

def show(title, sql):
    print(f"\n--- {title}")
    try:
        for row in conn.execute(sql).fetchall():
            print("  ", row)
    except Exception as e:
        print("   (could not run:", str(e).splitlines()[0], ")")

for t in ["clinical_trials", "pubmed_articles", "trial_publications",
          "trial_publication_references", "pubmed_fetch_queue", "pubmed_import_progress"]:
    show(f"rows in {t}", f"SELECT COUNT(*) FROM {t}")
show("ingestion_progress", "SELECT * FROM ingestion_progress")
show("trial status", "SELECT overall_status, COUNT(*) FROM clinical_trials GROUP BY 1 ORDER BY 2 DESC LIMIT 8")
show("pubmed_import_progress by status", "SELECT status, COUNT(*), SUM(articles_found) FROM pubmed_import_progress GROUP BY 1")
show("pubmed_fetch_queue by status", "SELECT status, COUNT(*) FROM pubmed_fetch_queue GROUP BY 1")
show("trial_publications by method", "SELECT match_method, reference_type, COUNT(*) FROM trial_publications GROUP BY 1,2")
show("trial_publication_references by type", "SELECT reference_type, COUNT(*) FROM trial_publication_references GROUP BY 1")

print("\n--- raw_data shape")
row = conn.execute("SELECT nct_id, pg_typeof(raw_data)::text, raw_data FROM clinical_trials LIMIT 1").fetchone()
if row:
    data = row[2] if isinstance(row[2], dict) else json.loads(row[2])
    print("   example:", row[0], "| column type:", row[1])
    print("   top-level keys:", list(data.keys()))
    proto = data.get("protocolSection", {})
    print("   protocolSection modules:", list(proto.keys()))
show("trials with results posted", "SELECT COUNT(*) FROM clinical_trials WHERE raw_data->>'hasResults' = 'true'")

print("\n--- live PubMed test")
URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/esearch.fcgi"
for nct in ["NCT04381936", "NCT00000102"]:
    for term in (f"{nct}[si]", f"clinicaltrials.gov/{nct.lower()}[SI]", nct):
        p = {"db": "pubmed", "term": term, "retmode": "json", "retmax": 3, "email": os.getenv("NCBI_EMAIL")}
        if os.getenv("NCBI_API_KEY"): p["api_key"] = os.getenv("NCBI_API_KEY")
        r = requests.get(URL, params=p, timeout=60).json()["esearchresult"]
        print(f"   {term!r}: count={r.get('count')} ids={r.get('idlist')}")
        print(f"      read as: {r.get('querytranslation')}")