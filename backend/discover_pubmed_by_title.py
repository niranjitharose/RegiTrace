"""Trial title & metadata-based PubMed candidate discovery and review CLI (Methods C & D).

Discovers candidate PubMed articles using trial titles, conditions, interventions,
investigators, and study timelines, scores them transparently with recorded evidence,
and stores candidates in `pubmed_title_match_candidates` WITHOUT automatically
promoting them into `trial_publications`.

Examples:
  python discover_pubmed_by_title.py --nct NCT00000419
  python discover_pubmed_by_title.py --test-ten
  python discover_pubmed_by_title.py --limit 25
  python discover_pubmed_by_title.py --list-candidates --status "Pending Review"
  python discover_pubmed_by_title.py --review 42 --decision Verified --reviewer alice
"""
from __future__ import annotations

import argparse
import json

from services.publication_matcher import (
    NcbiClient,
    connect_db,
    discover_candidates_for_trials,
    ensure_matching_schema,
    log_api_failure,
    review_candidate,
)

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


def select_unlinked_trials(conn, limit: int) -> list[str]:
    """Select unlinked trials not yet processed by title discovery."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT c.nct_id
            FROM clinical_trials c
            LEFT JOIN pubmed_title_discovery_progress p ON p.nct_id = c.nct_id
            WHERE p.nct_id IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM trial_publications tp WHERE tp.nct_id = c.nct_id
              )
            ORDER BY c.nct_id
            LIMIT %s
            """,
            (limit,),
        )
        return [r[0] for r in cur.fetchall()]


def list_candidates(conn, nct_id: str | None, status: str | None, limit: int) -> None:
    clauses = []
    params: list[object] = []
    if nct_id:
        clauses.append("nct_id = %s")
        params.append(nct_id.strip().upper())
    if status:
        clauses.append("candidate_status = %s")
        params.append(status)
    where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(limit)

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT id, nct_id, pmid, similarity_score, candidate_status, review_status,
                   article_title, evidence_details->'matched_signals'
            FROM pubmed_title_match_candidates
            {where}
            ORDER BY similarity_score DESC, id ASC
            LIMIT %s
            """,
            tuple(params),
        )
        rows = cur.fetchall()

    print(f"\nFound {len(rows)} candidate(s):")
    for cid, nct, pmid, score, cstat, rstat, atitle, signals in rows:
        print(f"  [{cid}] {nct} <-> PMID {pmid} | score={score:.4f} | status={cstat} ({rstat})")
        print(f"       Article: {(atitle or '')[:100]}")
        print(f"       Signals: {signals}")


def main() -> None:
    parser = argparse.ArgumentParser(description="RegiTrace Methods C & D: Title-based PubMed discovery")
    parser.add_argument("--nct", nargs="+", help="Specific NCT IDs to search")
    parser.add_argument("--test-ten", action="store_true", help="Run on the original 10 test NCT IDs")
    parser.add_argument("--limit", type=int, default=None, help="Discover candidates for up to N unlinked trials")
    parser.add_argument("--max-results", type=int, default=10, help="Max PMIDs fetched per query tier (default 10)")
    parser.add_argument("--max-candidates", type=int, default=15, help="Max unique PMIDs scored per trial (default 15)")
    parser.add_argument("--list-candidates", action="store_true", help="Inspect stored candidates instead of searching")
    parser.add_argument("--status", help="Filter for --list-candidates")
    parser.add_argument("--review", type=int, help="Candidate ID to review")
    parser.add_argument("--decision", choices=["Pending Review", "Verified", "Rejected", "Inconclusive"])
    parser.add_argument("--reviewer", default="human_reviewer")
    parser.add_argument("--notes", default=None)
    args = parser.parse_args()

    with connect_db() as conn:
        ensure_matching_schema(conn)

        if args.review is not None:
            if not args.decision:
                raise SystemExit("--decision is required with --review")
            res = review_candidate(conn, args.review, args.decision, args.reviewer, args.notes)
            print(json.dumps(res, indent=2))
            return

        if args.list_candidates:
            nct_filter = args.nct[0] if args.nct else None
            list_candidates(conn, nct_filter, args.status, args.limit or 50)
            return

        if args.nct:
            targets = [n.strip().upper() for n in args.nct]
        elif args.limit is not None:
            targets = select_unlinked_trials(conn, args.limit)
        else:
            targets = TEST_NCTS

        client = NcbiClient(on_failure=lambda rec: log_api_failure(conn, rec))
        stats = discover_candidates_for_trials(
            conn,
            client,
            targets,
            max_results_per_query=args.max_results,
            max_candidates_per_trial=args.max_candidates,
        )
        stats["api_requests_made"] = client.request_count
        stats["failed_api_requests"] = client.failed_requests

    print("\n====================================")
    print("TITLE-BASED CANDIDATE DISCOVERY REPORT")
    print("====================================")
    summary = {k: v for k, v in stats.items() if k != "per_trial"}
    print(json.dumps(summary, indent=2))
    for nct_id, info in stats["per_trial"].items():
        cands = info.get("candidates") or []
        print(f"\n[{nct_id}] candidates={len(cands)}")
        for c in cands[:5]:
            print(
                f"  PMID {c['pmid']} | score={c['similarity_score']:.4f} | "
                f"status={c['candidate_status']} | {(c['article_title'] or '')[:85]}"
            )
            print(f"    signals: {c['evidence_details']['matched_signals']}")


if __name__ == "__main__":
    main()
