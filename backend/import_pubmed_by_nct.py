
import os
import json
import time
import requests
import psycopg
from dotenv import load_dotenv
from xml.etree import ElementTree as ET

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL")
NCBI_EMAIL = os.getenv("NCBI_EMAIL")
NCBI_API_KEY = os.getenv("NCBI_API_KEY")

BASE_URL = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"

# Test the original 10 clinical trials.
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


def ncbi_request(endpoint, params):
    params["email"] = NCBI_EMAIL

    if NCBI_API_KEY:
        params["api_key"] = NCBI_API_KEY

    response = requests.get(
        f"{BASE_URL}/{endpoint}",
        params=params,
        timeout=120
    )

    response.raise_for_status()
    return response


def search_one_trial(nct_id):
    query = f"clinicaltrials.gov/{nct_id.lower()}[SI]"

    response = ncbi_request(
        "esearch.fcgi",
        {
            "db": "pubmed",
            "term": query,
            "retmode": "json",
            "retmax": 10000
        }
    )

    result = response.json()["esearchresult"]
    pmids = result.get("idlist", [])

    print(
        f"{nct_id}: PubMed found "
        f"{result.get('count', 0)} record(s)"
    )

    return pmids


def fetch_pubmed_records(pmids):
    articles = []

    for start in range(0, len(pmids), 200):
        batch = pmids[start:start + 200]

        response = ncbi_request(
            "efetch.fcgi",
            {
                "db": "pubmed",
                "id": ",".join(batch),
                "retmode": "xml"
            }
        )

        root = ET.fromstring(response.content)
        articles.extend(root.findall(".//PubmedArticle"))

        time.sleep(0.4)

    return articles


def get_text(element, path):
    found = element.find(path)

    if found is None:
        return None

    return "".join(found.itertext()).strip()


def extract_nct_ids(article):
    nct_ids = set()

    for databank in article.findall(
        ".//MedlineCitation/Article/DataBankList/DataBank"
    ):
        databank_name = get_text(databank, "DataBankName")

        if (
            databank_name
            and databank_name.strip().lower() == "clinicaltrials.gov"
        ):
            for accession in databank.findall(
                "./AccessionNumberList/AccessionNumber"
            ):
                value = (accession.text or "").strip().upper()

                if value.startswith("NCT"):
                    nct_ids.add(value)

    return nct_ids


def save_article(cursor, article):
    pmid = get_text(article, ".//MedlineCitation/PMID")

    if not pmid:
        return None

    title = get_text(article, ".//Article/ArticleTitle")

    abstract_parts = [
        "".join(item.itertext()).strip()
        for item in article.findall(
            ".//Article/Abstract/AbstractText"
        )
    ]

    abstract = "\n".join(
        part for part in abstract_parts if part
    )

    journal = get_text(article, ".//Article/Journal/Title")

    publication_date = (
        get_text(
            article,
            ".//Article/Journal/JournalIssue/PubDate/Year"
        )
        or get_text(
            article,
            ".//Article/Journal/JournalIssue/PubDate/MedlineDate"
        )
    )

    doi = None

    for article_id in article.findall(
        ".//PubmedData/ArticleIdList/ArticleId"
    ):
        if article_id.attrib.get("IdType") == "doi":
            doi = article_id.text
            break

    authors = []

    for author in article.findall(".//Article/AuthorList/Author"):
        name_parts = []

        for field in ("ForeName", "LastName", "CollectiveName"):
            value = get_text(author, field)

            if value:
                name_parts.append(value)

        if name_parts:
            authors.append(" ".join(name_parts))

    raw_data = ET.tostring(article, encoding="unicode")

    cursor.execute(
        """
        INSERT INTO pubmed_articles
            (pmid, title, abstract, authors, journal,
             publication_date, doi, raw_data)
        VALUES
            (%s, %s, %s, %s::jsonb, %s, %s, %s, %s::jsonb)
        ON CONFLICT (pmid) DO NOTHING
        """,
        (
            pmid,
            title,
            abstract,
            json.dumps(authors),
            journal,
            publication_date,
            doi,
            json.dumps({"xml": raw_data})
        )
    )

    return pmid


def main():
    if not DATABASE_URL:
        raise ValueError(
            "DATABASE_URL is missing from backend/.env"
        )

    total_links = 0
    total_existing = 0
    total_records_found = 0

    with psycopg.connect(DATABASE_URL) as connection:
        with connection.cursor() as cursor:

            for nct_id in TEST_NCTS:
                print(f"\nSearching {nct_id}...")

                try:
                    pmids = search_one_trial(nct_id)

                    if not pmids:
                        print("No PubMed records found.")
                        continue

                    articles = fetch_pubmed_records(pmids)
                    total_records_found += len(articles)

                    for article in articles:
                        extracted_ids = extract_nct_ids(article)

                        if nct_id not in extracted_ids:
                            continue

                        pmid = save_article(cursor, article)

                        if not pmid:
                            continue

                        cursor.execute(
                            """
                            INSERT INTO trial_publications
                                (nct_id, pmid, match_method,
                                 match_confidence, reference_type)
                            VALUES (%s, %s, %s, %s, %s)
                            ON CONFLICT (nct_id, pmid) DO NOTHING
                            """,
                            (
                                nct_id,
                                pmid,
                                "PubMed DataBankList ClinicalTrials.gov accession",
                                1.0,
                                "PUBMED_REGISTRY_LINK"
                            )
                        )

                        if cursor.rowcount > 0:
                            total_links += 1
                            print(
                                f"New link: {nct_id} -> PMID {pmid}"
                            )
                        else:
                            total_existing += 1
                            print(
                                f"Already linked: {nct_id} -> PMID {pmid}"
                            )

                    connection.commit()

                except requests.RequestException as error:
                    connection.rollback()
                    print(f"NCBI request failed for {nct_id}: {error}")

                except Exception as error:
                    connection.rollback()
                    print(f"Error processing {nct_id}: {error}")

                time.sleep(0.4)

    print("\n====================================")
    print("PUBMED IMPORT TEST COMPLETED")
    print("====================================")
    print("Trials checked:", len(TEST_NCTS))
    print("PubMed records fetched:", total_records_found)
    print("New publication links:", total_links)
    print("Already existing links:", total_existing)
    print("====================================")


if __name__ == "__main__":
    main()
