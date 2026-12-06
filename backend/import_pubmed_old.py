
import os
import time
import json
import requests
import psycopg
import xml.etree.ElementTree as ET
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
NCBI_EMAIL = os.getenv("NCBI_EMAIL")

BATCH_SIZE = 200
DELAY = 0.34

if not DATABASE_URL or not NCBI_EMAIL:
    raise RuntimeError("DATABASE_URL or NCBI_EMAIL missing from .env")

session = requests.Session()
session.headers.update({"User-Agent": f"RegiTrace/1.0 ({NCBI_EMAIL})"})


def get_text(element, path):
    found = element.find(path)
    return "".join(found.itertext()).strip() if found is not None else ""


def parse_article(article):
    medline = article.find("MedlineCitation")
    if medline is None:
        return None

    pmid = get_text(medline, "PMID")
    article_data = medline.find("Article")

    if not pmid or article_data is None:
        return None

    title = get_text(article_data, "ArticleTitle")

    abstract_parts = []
    for part in article_data.findall("Abstract/AbstractText"):
        label = part.attrib.get("Label", "")
        value = "".join(part.itertext()).strip()
        abstract_parts.append(f"{label}: {value}" if label else value)

    authors = []
    for author in article_data.findall("AuthorList/Author"):
        name = " ".join(filter(None, [
            get_text(author, "ForeName"),
            get_text(author, "LastName")
        ]))
        if name:
            authors.append(name)

    journal = get_text(article_data, "Journal/Title")
    publication_date = get_text(
        article_data, "Journal/JournalIssue/PubDate"
    )

    if not publication_date:
        publication_date = get_text(article_data, "ArticleDate")

    doi = ""
    for item in article_data.findall("ELocationID"):
        if item.attrib.get("EIdType") == "doi":
            doi = "".join(item.itertext()).strip()
            break

    if not doi:
        for item in article.findall(".//ArticleId"):
            if item.attrib.get("IdType") == "doi":
                doi = "".join(item.itertext()).strip()
                break

    return {
        "pmid": pmid,
        "title": title,
        "abstract": "\n".join(abstract_parts),
        "authors": authors,
        "journal": journal,
        "publication_date": publication_date,
        "doi": doi,
        "raw_data": {"source": "PubMed EFetch"}
    }


def fetch_batch(pmids):
    url = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/efetch.fcgi"

    for attempt in range(5):
        try:
            response = session.post(
                url,
                data={
                    "db": "pubmed",
                    "id": ",".join(pmids),
                    "retmode": "xml",
                    "email": NCBI_EMAIL
                },
                timeout=120
            )
            response.raise_for_status()
            return ET.fromstring(response.content)

        except Exception as error:
            print(f"Fetch attempt {attempt + 1} failed: {error}")
            time.sleep(2 ** attempt)

    return None


def main():
    processed = 0
    failed_batches = 0

    with psycopg.connect(DATABASE_URL) as conn:
        while True:
            with conn.cursor() as cur:
                cur.execute("""
                    SELECT DISTINCT r.pmid
                    FROM trial_publication_references r
                    LEFT JOIN pubmed_articles p ON p.pmid = r.pmid
                    WHERE p.pmid IS NULL
                    ORDER BY r.pmid
                    LIMIT %s
                """, (BATCH_SIZE,))

                pmids = [row[0] for row in cur.fetchall()]

            if not pmids:
                break

            root = fetch_batch(pmids)

            if root is None:
                failed_batches += 1
                print("Batch failed. Stopping safely; rerun to resume.")
                break

            articles = []
            for article in root.findall(".//PubmedArticle"):
                parsed = parse_article(article)
                if parsed:
                    articles.append(parsed)

            try:
                with conn.cursor() as cur:
                    for item in articles:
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

                conn.commit()
                processed += len(articles)
                print(
                    f"Imported this run: {processed:,} | "
                    f"Last batch: {len(articles)} articles"
                )

            except Exception:
                conn.rollback()
                raise

            time.sleep(DELAY)

    print("\nPubMed import finished.")
    print(f"Articles imported this run: {processed:,}")
    print(f"Failed batches: {failed_batches}")


if __name__ == "__main__":
    main()
