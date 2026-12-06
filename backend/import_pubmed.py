
import os
import json
import time
import requests
import psycopg
import xml.etree.ElementTree as ET
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
NCBI_EMAIL = os.getenv("NCBI_EMAIL")
NCBI_API_KEY = os.getenv("NCBI_API_KEY")

BATCH_SIZE = 200
MAX_MISSING_ATTEMPTS = 3
MAX_REQUEST_RETRIES = 5
DELAY = 0.36

if not DATABASE_URL or not NCBI_EMAIL:
    raise RuntimeError("DATABASE_URL or NCBI_EMAIL missing in .env")

session = requests.Session()
session.headers.update({
    "User-Agent": f"RegiTrace/1.0 ({NCBI_EMAIL})"
})


def article_text(element, path):
    node = element.find(path)
    return "".join(node.itertext()).strip() if node is not None else ""


def parse_article(article):
    medline = article.find("MedlineCitation")
    if medline is None:
        return None

    pmid = article_text(medline, "PMID")
    article_node = medline.find("Article")

    if not pmid or article_node is None:
        return None

    abstract_parts = []
    for part in article_node.findall("Abstract/AbstractText"):
        label = part.attrib.get("Label", "")
        value = "".join(part.itertext()).strip()
        if value:
            abstract_parts.append(
                f"{label}: {value}" if label else value
            )

    authors = []
    for author in article_node.findall("AuthorList/Author"):
        collective = article_text(author, "CollectiveName")
        name = " ".join(filter(None, [
            article_text(author, "ForeName"),
            article_text(author, "LastName")
        ]))
        if collective:
            authors.append(collective)
        elif name:
            authors.append(name)

    doi = ""
    for item in article_node.findall("ELocationID"):
        if item.attrib.get("EIdType") == "doi":
            doi = "".join(item.itertext()).strip()
            break

    if not doi:
        for item in article.findall(".//ArticleId"):
            if item.attrib.get("IdType") == "doi":
                doi = "".join(item.itertext()).strip()
                break

    pub_date = article_node.find("Journal/JournalIssue/PubDate")
    publication_date = (
        "".join(pub_date.itertext()).strip()
        if pub_date is not None else ""
    )

    return {
        "pmid": pmid,
        "title": article_text(article_node, "ArticleTitle"),
        "abstract": "\n".join(abstract_parts),
        "authors": authors,
        "journal": article_text(article_node, "Journal/Title"),
        "publication_date": publication_date,
        "doi": doi,
        "raw_data": {"source": "PubMed EFetch"}
    }


def fetch_batch(pmids):
    url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"

    payload = {
        "db": "pubmed",
        "id": ",".join(pmids),
        "retmode": "xml",
        "email": NCBI_EMAIL
    }

    if NCBI_API_KEY:
        payload["api_key"] = NCBI_API_KEY

    for attempt in range(MAX_REQUEST_RETRIES):
        try:
            response = session.post(
                url,
                data=payload,
                timeout=(20, 180)
            )
            response.raise_for_status()
            return ET.fromstring(response.content)

        except (requests.RequestException, ET.ParseError) as error:
            wait = min(60, 2 ** (attempt + 1))
            print(
                f"PubMed request failed "
                f"({attempt + 1}/{MAX_REQUEST_RETRIES}): {error}"
            )

            if attempt + 1 < MAX_REQUEST_RETRIES:
                print(f"Retrying in {wait} seconds...")
                time.sleep(wait)

    return None


def get_pending_batch(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT pmid
            FROM pubmed_fetch_queue
            WHERE status = 'PENDING'
            ORDER BY pmid
            LIMIT %s
        """, (BATCH_SIZE,))
        return [row[0] for row in cur.fetchall()]


def save_batch(conn, requested_pmids, root):
    articles_by_pmid = {}

    for article_node in root.findall(".//PubmedArticle"):
        parsed = parse_article(article_node)
        if parsed:
            articles_by_pmid[parsed["pmid"]] = parsed

    imported = 0
    not_found = 0

    with conn.cursor() as cur:
        for pmid, item in articles_by_pmid.items():
            cur.execute("""
                INSERT INTO pubmed_articles
                (pmid, title, abstract, authors, journal,
                 publication_date, doi, raw_data)
                VALUES (%s, %s, %s, %s::jsonb, %s, %s, %s, %s::jsonb)
                ON CONFLICT (pmid) DO NOTHING
            """, (
                item["pmid"],
                item["title"],
                item["abstract"],
                json.dumps(item["authors"]),
                item["journal"],
                item["publication_date"],
                item["doi"],
                json.dumps(item["raw_data"])
            ))

            cur.execute("""
                UPDATE pubmed_fetch_queue
                SET status = 'IMPORTED',
                    updated_at = NOW(),
                    last_error = NULL
                WHERE pmid = %s
            """, (pmid,))

            imported += 1

        missing_pmids = set(requested_pmids) - set(articles_by_pmid)

        for pmid in missing_pmids:
            cur.execute("""
                UPDATE pubmed_fetch_queue
                SET attempts = attempts + 1,
                    status = CASE
                        WHEN attempts + 1 >= %s THEN 'NOT_FOUND'
                        ELSE 'PENDING'
                    END,
                    last_error = 'Not returned by PubMed EFetch',
                    updated_at = NOW()
                WHERE pmid = %s
                  AND status = 'PENDING'
            """, (MAX_MISSING_ATTEMPTS, pmid))

            cur.execute("""
                SELECT status FROM pubmed_fetch_queue
                WHERE pmid = %s
            """, (pmid,))
            row = cur.fetchone()
            if row and row[0] == "NOT_FOUND":
                not_found += 1

    conn.commit()
    return imported, not_found


def mark_failed_batch(conn, pmids, error):
    with conn.cursor() as cur:
        cur.execute("""
            UPDATE pubmed_fetch_queue
            SET status = 'FAILED',
                attempts = attempts + 1,
                last_error = %s,
                updated_at = NOW()
            WHERE pmid = ANY(%s)
              AND status = 'PENDING'
        """, (str(error)[:1000], pmids))
    conn.commit()


def show_progress(conn):
    with conn.cursor() as cur:
        cur.execute("""
            SELECT status, COUNT(*)
            FROM pubmed_fetch_queue
            GROUP BY status
            ORDER BY status
        """)
        print("\nQueue status:")
        for status, count in cur.fetchall():
            print(f"  {status}: {count:,}")


def main():
    total_imported = 0
    total_not_found = 0

    print("RegiTrace PubMed resume importer")
    print("Existing downloaded articles will not be overwritten.")

    with psycopg.connect(DATABASE_URL) as conn:
        # Reconcile queue with articles already in the database.
        with conn.cursor() as cur:
            cur.execute("""
                UPDATE pubmed_fetch_queue q
                SET status = 'IMPORTED',
                    updated_at = NOW(),
                    last_error = NULL
                WHERE EXISTS (
                    SELECT 1
                    FROM pubmed_articles p
                    WHERE p.pmid = q.pmid
                )
                AND q.status <> 'IMPORTED'
            """)
        conn.commit()

        while True:
            pmids = get_pending_batch(conn)

            if not pmids:
                print("\nNo PENDING PMIDs remain.")
                break

            print(f"\nRequesting {len(pmids)} PMIDs...")

            root = fetch_batch(pmids)

            if root is None:
                mark_failed_batch(
                    conn, pmids,
                    "PubMed request failed after retries"
                )
                print("Batch marked FAILED. Continuing with next batch.")
                show_progress(conn)
                time.sleep(DELAY)
                continue

            try:
                imported, not_found = save_batch(
                    conn, pmids, root
                )
            except Exception as error:
                conn.rollback()
                mark_failed_batch(conn, pmids, error)
                print(f"Database batch failed: {error}")
                continue

            total_imported += imported
            total_not_found += not_found

            print(
                f"Imported this run: {total_imported:,} | "
                f"Articles in batch: {imported} | "
                f"Not found after retries: {not_found}"
            )

            time.sleep(DELAY)

        show_progress(conn)

    print("\nImporter stopped normally.")
    print(f"Articles imported this run: {total_imported:,}")
    print(f"PMIDs marked NOT_FOUND this run: {total_not_found:,}")


if __name__ == "__main__":
    main()
