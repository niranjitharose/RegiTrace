"""Structured PubMed Secondary Source Identifier ([SI]) matching for RegiTrace.

Supports:
  1. Single or small-batch NCT lookup using `clinicaltrials.gov/<nct_id>[SI]`.
  2. Scalable bulk harvesting of `ClinicalTrials.gov[SI]` partitioned by `[uid]`
     slices so all records can be paginated without hitting NCBI's 10,000 limit.

Validates that MedlineCitation/Article/DataBankList/DataBank/DataBankName identifies
ClinicalTrials.gov before accepting any NCT accession, preserves existing records,
and never overwrites existing trial_publications provenance.

Examples:
  python import_pubmed_by_nct.py --nct NCT00000419
  python import_pubmed_by_nct.py --test-ten
  python import_pubmed_by_nct.py --bulk-si --max-slices 2
"""
from __future__ import annotations

import argparse
import json

from services.publication_matcher import (
    NcbiClient,
    connect_db,
    ensure_matching_schema,
    log_api_failure,
    run_method_b_bulk_si,
    run_method_b_per_nct,
)

KNOWN_TEST_NCT = "NCT00000419"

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


def main() -> None:
    parser = argparse.ArgumentParser(description="RegiTrace Method B: PubMed [SI] NCT matcher")
    parser.add_argument("--nct", nargs="+", help="One or more NCT IDs to search via clinicaltrials.gov/<nct>[SI]")
    parser.add_argument("--test-ten", action="store_true", help="Run on the original 10 test NCT IDs")
    parser.add_argument("--bulk-si", action="store_true", help="Harvest ClinicalTrials.gov[SI] in [uid] slices")
    parser.add_argument("--max-slices", type=int, default=None, help="Limit bulk slices processed in this run")
    parser.add_argument("--no-resume", action="store_true", help="Do not skip COMPLETED slices in bulk mode")
    args = parser.parse_args()

    with connect_db() as conn:
        ensure_matching_schema(conn)
        client = NcbiClient(on_failure=lambda rec: log_api_failure(conn, rec))

        if args.bulk_si:
            stats = run_method_b_bulk_si(
                conn,
                client,
                resume=not args.no_resume,
                max_slices=args.max_slices,
            )
        else:
            if args.nct:
                target_ncts = [n.strip().upper() for n in args.nct]
            elif args.test_ten:
                target_ncts = TEST_NCTS
            else:
                target_ncts = [KNOWN_TEST_NCT, *TEST_NCTS]
            stats = run_method_b_per_nct(conn, client, target_ncts)

        stats["api_requests_made"] = client.request_count
        stats["failed_api_requests"] = client.failed_requests

    print("\n====================================")
    print("PUBMED STRUCTURED [SI] MATCH REPORT")
    print("====================================")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
