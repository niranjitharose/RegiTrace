
import os
import time
import requests
import psycopg

from dotenv import load_dotenv
from psycopg.types.json import Jsonb

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
API_URL = "https://clinicaltrials.gov/api/v2/studies"
PAGE_SIZE = 1000


def connect_db():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL missing from backend/.env")

    return psycopg.connect(DATABASE_URL)


def save_page(conn, studies):
    saved = 0

    with conn.cursor() as cur:
        for study in studies:
            protocol = study.get("protocolSection", {})

            identification = protocol.get(
                "identificationModule", {}
            )
            status = protocol.get("statusModule", {})
            design = protocol.get("designModule", {})

            nct_id = identification.get("nctId")

            if not nct_id:
                continue

            title = identification.get("briefTitle")
            overall_status = status.get("overallStatus")
            study_type = design.get("studyType")

            last_update = status.get(
                "studyLastUpdatePostDateStruct", {}
            ).get("date") or None

            cur.execute(
                """
                INSERT INTO clinical_trials (
                    nct_id,
                    title,
                    overall_status,
                    study_type,
                    last_update_posted,
                    raw_data
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (nct_id)
                DO UPDATE SET
                    title = EXCLUDED.title,
                    overall_status = EXCLUDED.overall_status,
                    study_type = EXCLUDED.study_type,
                    last_update_posted = EXCLUDED.last_update_posted,
                    raw_data = EXCLUDED.raw_data,
                    imported_at = NOW()
                """,
                (
                    nct_id,
                    title,
                    overall_status,
                    study_type,
                    last_update,
                    Jsonb(study)
                )
            )
            saved += 1

    conn.commit()
    return saved


def get_api_page(session, params):
    for attempt in range(1, 6):
        try:
            response = session.get(
                API_URL,
                params=params,
                timeout=180
            )
            response.raise_for_status()
            return response.json()

        except requests.RequestException as error:
            print(f"Request failed (attempt {attempt}/5): {error}")

            if attempt == 5:
                raise

            time.sleep(attempt * 5)


def run_recovery():
    params = {
        "format": "json",
        "pageSize": PAGE_SIZE,
        "countTotal": "true"
    }

    page_token = None
    page_number = 0
    total_saved_this_run = 0
    expected_total = None

    with connect_db() as conn:
        with requests.Session() as session:

            while True:
                request_params = params.copy()

                if page_token:
                    request_params.pop("countTotal", None)
                    request_params["pageToken"] = page_token

                data = get_api_page(session, request_params)

                if expected_total is None:
                    expected_total = data.get("totalCount")
                    print("Official API total:", expected_total)

                studies = data.get("studies", [])
                page_number += 1

                saved = save_page(conn, studies)
                total_saved_this_run += saved

                print(
                    f"Page {page_number} | "
                    f"Saved/updated: {saved} | "
                    f"This run: {total_saved_this_run}"
                )

                page_token = data.get("nextPageToken")

                if not page_token:
                    break

                time.sleep(0.3)

        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*) FROM clinical_trials"
            )
            actual_count = cur.fetchone()[0]

            print("\n========== IMPORT REPORT ==========")
            print("API total:", expected_total)
            print("Database total:", actual_count)
            print("Records processed this run:", total_saved_this_run)

            if expected_total is not None and actual_count >= expected_total:
                result = "COMPLETED"
                print("Registry count reached.")
            else:
                result = "NEEDS_REVIEW"
                print("Count mismatch. Check the import before declaring completion.")

            cur.execute(
                """
                INSERT INTO ingestion_progress
                    (source, records_imported, last_run, status)
                VALUES (%s, %s, NOW(), %s)
                ON CONFLICT (source)
                DO UPDATE SET
                    records_imported = EXCLUDED.records_imported,
                    last_run = NOW(),
                    status = EXCLUDED.status
                """,
                ("ClinicalTrials.gov", actual_count, result)
            )

        conn.commit()


if __name__ == "__main__":
    run_recovery()
