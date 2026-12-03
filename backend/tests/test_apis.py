"""Live smoke test: talks to the real ClinicalTrials.gov and PubMed.   Run:  python -m tests.test_apis"""
from services import clinical_trials as ct
from services import pubmed

print("Testing ClinicalTrials.gov...")
print(f"  'breast cancer' matches {ct.count_studies(condition='breast cancer'):,} studies")
for study in ct.iter_studies(condition="breast cancer", status="COMPLETED", max_records=3):
    t = ct.parse_study(study)
    print(f"\n  {t['nct_id']} - {t['title'][:70]}")
    print(f"    sponsor={t['sponsor']} | phase={t['phase']} | status={t['status']} | area={t['research_area']}")
    print(f"    start={t['start_date']} | completion={t['completion_date']} | results posted={t['has_results']}")
    print(f"    outcomes={len(t['outcomes'])} | serious adverse events={len(t['adverse_events'])} | "
          f"registry paper links={len(t['references'])}")
    blanks = [k for k in ("title", "sponsor", "status", "start_date") if not t[k]]
    if not t["outcomes"]:
        blanks.append("outcomes")
    if blanks:
        print(f"    WARNING: empty fields: {', '.join(blanks)}")

print("\nTesting PubMed...")
for a in pubmed.search_pubmed("breast cancer clinical trial results", max_results=3):
    print(f"  {a['pmid']} ({a['pub_year']}) - {a['title'][:80]}")
    print(f"    abstract: {(a['abstract'] or '(none)')[:80]}...  NCT ids: {a['nct_ids'] or 'none'}")

print("\nAPI tests completed.")
