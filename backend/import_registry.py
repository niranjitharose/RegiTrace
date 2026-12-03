
import os
import time
import requests

from dotenv import load_dotenv
import psycopg
from psycopg.types.json import Jsonb

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")

API_URL = "https://clinicaltrials.gov/api/v2/studies"
PAGE_SIZE = 1000


def get_database_connection():
    if not DATABASE_URL:
        raise RuntimeError("DATABASE_URL is missing from .env")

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
                "studyFirstPostDateStruct", {}
            )

            # Use the actual last-update date when available.
            last_update = status.get(
                "studyLastUpdatePostDateStruct", {}
            ).get("date")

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


def import_all_trials():
    params = {
        "format": "json",
        "pageSize": PAGE_SIZE,
        "countTotal": "true"
    }

    page_token = None
    total_saved = 0
    page_number = 0

    with get_database_connection() as conn:
        session = requests.Session()

        while True:
            request_params = params.copy()

            if page_token:
                request_params.pop("countTotal", None)
                request_params["pageToken"] = page_token

            try:
                response = session.get(
                    API_URL,
                    params=request_params,
                    timeout=120
                )
                response.raise_for_status()
                data = response.json()

            except requests.RequestException as error:
                print("API request failed:", error)
                print("Stop safely and rerun the importer.")
                break

            studies = data.get("studies", [])
            page_number += 1

            if page_number == 1:
                print(
                    "Total studies reported by API:",
                    data.get("totalCount", "Not supplied")
                )

            saved = save_page(conn, studies)
            total_saved += saved

            print(
                f"Page {page_number}: "
                f"{saved} records saved. "
                f"Run total: {total_saved}"
            )

            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO ingestion_progress
                        (source, records_imported, last_run, status)
                    VALUES (%s, %s, NOW(), %s)
                    ON CONFLICT (source)
                    DO UPDATE SET
                        records_imported =
                            ingestion_progress.records_imported
                            + EXCLUDED.records_imported,
                        last_run = NOW(),
                        status = EXCLUDED.status
                    """,
                    ("ClinicalTrials.gov", saved, "RUNNING")
                )

            conn.commit()

            page_token = data.get("nextPageToken")

            if not page_token:
                break

            time.sleep(0.2)

        session.close()

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO ingestion_progress
                    (source, last_run, status)
                VALUES (%s, NOW(), %s)
                ON CONFLICT (source)
                DO UPDATE SET
                    last_run = NOW(),
                    status = EXCLUDED.status
                """,
                ("ClinicalTrials.gov", "COMPLETED")
            )

        conn.commit()

    print("Import finished. Records processed:", total_saved)


if __name__ == "__main__":
    import_all_trials()

