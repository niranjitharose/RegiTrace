"""PubMed (NCBI E-utilities) client.

We never download all of PubMed (tens of millions of papers). We fetch only the papers that
belong to our trials, found in two ways:
  1. PMIDs listed in the trial's registry record (done in clinical_trials.parse_study)
  2. a PubMed search for the trial's NCT number (find_articles_for_trials below)

Limits: 3 requests/second without an API key, 10/second with one (free from NCBI).
"""
import os
import re
import time
import xml.etree.ElementTree as ET
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

BASE = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils/"
TOOL = os.getenv("NCBI_TOOL") or "regitrace"
EMAIL = os.getenv("NCBI_EMAIL") or ""
API_KEY = os.getenv("NCBI_API_KEY") or ""
SECONDS_BETWEEN_CALLS = 0.12 if API_KEY else 0.4

_session = requests.Session()
_last_call = 0.0


def _post(endpoint, data, retries=5):
    """POST to an E-utility with the required politeness parameters. Returns the response text."""
    global _last_call
    payload = dict(data, tool=TOOL)
    if EMAIL:
        payload["email"] = EMAIL
    if API_KEY:
        payload["api_key"] = API_KEY
    for attempt in range(retries):
        wait = SECONDS_BETWEEN_CALLS - (time.time() - _last_call)
        if wait > 0:
            time.sleep(wait)
        _last_call = time.time()
        try:
            resp = _session.post(BASE + endpoint, data=payload, timeout=120)
        except requests.RequestException:
            if attempt == retries - 1:
                raise
            time.sleep(3 * (attempt + 1))
            continue
        if resp.status_code == 429 or resp.status_code >= 500 or "API rate limit exceeded" in resp.text[:200]:
            time.sleep(2 * (attempt + 1))
            continue
        resp.raise_for_status()
        return resp.text
    raise RuntimeError("PubMed kept failing after several retries")


def esearch(term, retmax=100):
    """PMIDs matching a PubMed search term."""
    import json
    text = _post("esearch.fcgi", {"db": "pubmed", "term": term, "retmax": retmax, "retmode": "json"})
    return json.loads(text).get("esearchresult", {}).get("idlist", [])


def _text(el):
    return "".join(el.itertext()).strip() if el is not None else ""


def parse_articles_xml(xml_text):
    """Turn an efetch XML response into a list of article dicts."""
    root = ET.fromstring(xml_text)
    articles = []
    for art in root.findall("PubmedArticle"):
        cit = art.find("MedlineCitation")
        article = cit.find("Article") if cit is not None else None
        if article is None:
            continue
        parts = []
        for at in article.findall("Abstract/AbstractText"):
            label, body = at.get("Label"), _text(at)
            if body:
                parts.append(f"{label}: {body}" if label else body)
        year = article.findtext("Journal/JournalIssue/PubDate/Year")
        if not year:
            m = re.search(r"\d{4}", article.findtext("Journal/JournalIssue/PubDate/MedlineDate") or "")
            year = m.group(0) if m else None
        doi = None
        for aid in art.findall("PubmedData/ArticleIdList/ArticleId"):
            if aid.get("IdType") == "doi":
                doi = _text(aid)
        ncts = []
        for db_node in article.findall("DataBankList/DataBank"):
            db_name = _text(db_node.find("DataBankName")).strip().lower()
            if db_name == "clinicaltrials.gov":
                for acc in db_node.findall("AccessionNumberList/AccessionNumber"):
                    val = _text(acc).strip().upper()
                    if re.fullmatch(r"NCT\d{8}", val) and val not in ncts:
                        ncts.append(val)
        articles.append({
            "pmid": _text(cit.find("PMID")),
            "title": _text(article.find("ArticleTitle")),
            "abstract": "\n".join(parts) or None,
            "journal": article.findtext("Journal/Title"),
            "pub_year": int(year) if year else None,
            "doi": doi,
            "nct_ids": ncts,
        })
    return articles


def fetch_articles(pmids, batch_size=200):
    """Full details (title, abstract, journal, year, DOI) for a list of PMIDs."""
    pmids = [str(p) for p in pmids]
    out = []
    for i in range(0, len(pmids), batch_size):
        batch = pmids[i:i + batch_size]
        xml_text = _post("efetch.fcgi", {"db": "pubmed", "id": ",".join(batch),
                                         "retmode": "xml", "rettype": "abstract"})
        out.extend(parse_articles_xml(xml_text))
    return out


def search_pubmed(query, max_results=5):
    """Simple keyword search that returns full articles (used by the smoke test)."""
    return fetch_articles(esearch(query, retmax=max_results))


def find_articles_for_trials(nct_ids):
    """Find papers whose PubMed record cites these NCT numbers.

    One search covers many trials. We then use the NCT numbers listed inside each
    paper's record to work out which paper belongs to which trial.
    Returns {nct_id: [article, ...]} (only trials that have at least one paper).
    """
    wanted = {n.upper() for n in nct_ids}
    term = " OR ".join(f"{n}[si]" for n in sorted(wanted))
    pmids = esearch(term, retmax=1000)
    found = {}
    for article in fetch_articles(pmids):
        for nct in article["nct_ids"]:
            if nct.upper() in wanted:
                found.setdefault(nct.upper(), []).append(article)
    return found
