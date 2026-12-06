"""Unified RegiTrace publication matching pipeline and reporting runner.

Coordinates Methods A, B, C, and D, logs runs in `pubmed_matching_runs`,
and prints a report keeping verified publication connections strictly separate
from unverified candidates.

Examples:
  python match_publications.py --mode test-known
  python match_publications.py --mode test-ten
  python match_publications.py --mode method-a
  python match_publications.py --mode report
"""
from __future__ import annotations

import argparse
import json

from services.publication_matcher import (
    NcbiClient,
    connect_db,
    discover_candidates_for_trials,
    ensure_matching_schema,
    generate_database_report,
    log_api_failure,
    run_method_a_registry_references,
    run_method_b_bulk_si,
    run_method_b_per_nct,
)

KNOWN_NCT = "NCT00000419"
TEST_NCTS = [
    "NCT00000102",
    "NCT00000104",
    "NCT00000105",
    "NCT00000106",
    "NCT00000107",
    "NCT00000108",
    "NCT00000110",
    "NCT00000111",
    "NCT00000117",
    "NCT00000119",
]


def print_report(run_stats: dict, db_report: dict) -> None:
    print("\n============================================================")
    print("REGITRACE PUBLICATION MATCHING REPORT")
    print("============================================================")
    if run_stats:
        print("\n--- Run Summary ---")
        print(f"  Total trials checked              : {run_stats.get('trials_checked', 0):,}")
        print(f"  Total PubMed articles examined    : {run_stats.get('articles_examined', 0):,}")
        print(f"  Explicit registry matches (A)     : {run_stats.get('method_a_matched', 0):,} (new={run_stats.get('method_a_new', 0):,})")
        print(f"  Structured NCT [SI] matches (B)   : {run_stats.get('method_b_matched', 0):,} (new={run_stats.get('method_b_new', 0):,})")
        print(f"  Title-based candidates (C/D)      : {run_stats.get('candidates_discovered', 0):,}")
        print(f"  Verified connections added        : {run_stats.get('verified_added', 0):,}")
        print(f"  Failed API requests               : {run_stats.get('failed_api_requests', 0):,}")

    print("\n--- Database Totals (Verified vs Candidates) ---")
    print(f"  Total clinical trials             : {db_report['total_trials']:,}")
    print(f"  Total PubMed articles             : {db_report['total_pubmed_articles']:,}")
    print(f"  Distinct trials with verified link: {db_report['distinct_connected_trials']:,}")
    print(f"  Trials without verified links     : {db_report['trials_without_verified_links']:,}")
    print(f"  Verified trial_publications total : {db_report['verified_connections_total']:,}")
    for method, cnt in db_report["verified_connections_by_method"].items():
        print(f"    - {method}: {cnt:,}")
    print(f"  Registry references total         : {db_report['registry_references_total']:,}")
    print(f"  Unverified/Candidate table total  : {db_report['candidates_total']:,}")
    print(f"    - Pending Review                : {db_report['candidates_by_status'].get('Pending Review', 0):,}")
    print(f"    - Verified (human-reviewed)     : {db_report['candidates_by_status'].get('Verified', 0):,}")
    print(f"    - Rejected                      : {db_report['candidates_by_status'].get('Rejected', 0):,}")
    print(f"    - Inconclusive                  : {db_report['candidates_by_status'].get('Inconclusive', 0):,}")
    print(f"  Unresolved logged API failures    : {db_report['unresolved_api_failures']:,}")
    print("============================================================")


def run_targeted_pipeline(conn, ncts: list[str], mode: str, include_title_discovery: bool = True) -> dict:
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO pubmed_matching_runs (run_mode, status) VALUES (%s, 'RUNNING') RETURNING id",
            (mode,),
        )
        run_id = cur.fetchone()[0]
    conn.commit()

    client = NcbiClient(on_failure=lambda rec: log_api_failure(conn, rec, run_id=run_id))
    method_a = run_method_a_registry_references(conn, nct_ids=ncts)
    method_b = run_method_b_per_nct(conn, client, ncts)
    method_cd = (
        discover_candidates_for_trials(conn, client, ncts)
        if include_title_discovery
        else {"trials_checked": 0, "articles_examined": 0, "candidates_discovered": 0, "per_trial": {}}
    )

    run_stats = {
        "trials_checked": len(ncts),
        "articles_examined": method_b["articles_examined"] + method_cd["articles_examined"],
        "method_a_matched": method_a["matched_in_pubmed_articles"],
        "method_a_new": method_a["new_links_added"],
        "method_b_matched": method_b["si_matches_validated"],
        "method_b_new": method_b["new_links_added"],
        "candidates_discovered": method_cd["candidates_discovered"],
        "verified_added": method_a["new_links_added"] + method_b["new_links_added"],
        "failed_api_requests": client.failed_requests,
        "api_requests_made": client.request_count,
        "method_a": method_a,
        "method_b": method_b,
        "method_cd": {k: v for k, v in method_cd.items() if k != "per_trial"},
    }

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE pubmed_matching_runs
            SET status = 'COMPLETED', finished_at = NOW(), stats = %s::jsonb
            WHERE id = %s
            """,
            (json.dumps(run_stats), run_id),
        )
    conn.commit()
    return {"run_stats": run_stats, "method_cd": method_cd, "method_b": method_b}


def main() -> None:
    parser = argparse.ArgumentParser(description="RegiTrace publication matching orchestrator & reporter")
    parser.add_argument(
        "--mode",
        choices=["test-known", "test-ten", "method-a", "bulk-si", "report"],
        default="report",
    )
    parser.add_argument("--max-slices", type=int, default=None, help="Limit slices in bulk-si mode")
    parser.add_argument("--no-title-discovery", action="store_true", help="Skip Method C/D in test modes")
    args = parser.parse_args()

    with connect_db() as conn:
        ensure_matching_schema(conn)
        run_stats: dict = {}

        if args.mode == "test-known":
            res = run_targeted_pipeline(conn, [KNOWN_NCT], "test-known", not args.no_title_discovery)
            run_stats = res["run_stats"]
        elif args.mode == "test-ten":
            res = run_targeted_pipeline(conn, TEST_NCTS, "test-ten", not args.no_title_discovery)
            run_stats = res["run_stats"]
        elif args.mode == "method-a":
            a_stats = run_method_a_registry_references(conn, nct_ids=None, record_evidence=False)
            run_stats = {
                "trials_checked": 0,
                "articles_examined": 0,
                "method_a_matched": a_stats["matched_in_pubmed_articles"],
                "method_a_new": a_stats["new_links_added"],
                "verified_added": a_stats["new_links_added"],
                "failed_api_requests": 0,
            }
        elif args.mode == "bulk-si":
            client = NcbiClient(on_failure=lambda rec: log_api_failure(conn, rec))
            b_stats = run_method_b_bulk_si(conn, client, resume=True, max_slices=args.max_slices)
            run_stats = {
                "trials_checked": 0,
                "articles_examined": b_stats["articles_examined"],
                "method_b_matched": b_stats["si_links_discovered"],
                "method_b_new": b_stats["new_links_added"],
                "verified_added": b_stats["new_links_added"],
                "failed_api_requests": client.failed_requests,
            }

        db_report = generate_database_report(conn)
        print_report(run_stats, db_report)


if __name__ == "__main__":
    main()
