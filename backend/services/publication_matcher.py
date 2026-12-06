"""RegiTrace ClinicalTrials.gov <-> PubMed publication matching & scoring core.

Implements four complementary matching methods without destroying or overwriting
existing records or provenance:
  - Method A: Explicit ClinicalTrials.gov registry references (trial_publication_references)
  - Method B: PubMed Secondary Source Identifier ([SI] / DataBankList ClinicalTrials.gov)
  - Method C: Trial title & metadata discovery (PubMed E-utilities + local articles)
  - Method D: Transparent, evidence-based candidate scoring stored in pubmed_title_match_candidates
"""
from __future__ import annotations

import json
import os
import re
import time
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, Callable, Iterable
import psycopg
import requests
from dotenv import load_dotenv

BACKEND_DIR = Path(__file__).resolve().parent.parent
load_dotenv(BACKEND_DIR / ".env")

EUTILS_BASE = "https://eutils.ncbi.nlm.nih.gov/entrez/eutils"
NCT_RE = re.compile(r"\b(NCT\d{8})\b", re.IGNORECASE)
NCT_EXACT_RE = re.compile(r"^NCT\d{8}$")

TITLE_STOPWORDS = {
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from", "in", "into",
    "is", "it", "of", "on", "or", "that", "the", "to", "with", "via", "vs", "versus",
    "study", "trial", "clinical", "randomized", "randomised", "controlled", "control",
    "double", "single", "blind", "blinded", "open", "label", "placebo", "multicenter",
    "multi", "center", "centre", "phase", "arm", "arms", "group", "groups",
    "safety", "efficacy", "effectiveness", "tolerability", "pharmacokinetics",
    "treatment", "therapy", "therapeutic", "intervention", "using", "use", "used",
    "effect", "effects", "influence", "impact", "alter", "assess", "assessment",
    "evaluation", "evaluate", "evaluating", "compare", "comparison", "comparing",
    "measured", "measure", "measurement", "patients", "patient", "subjects",
    "subject", "participants", "healthy", "volunteers", "human", "humans", "adult",
    "adults", "does", "degree", "centigrade", "targets", "target", "role",
    "analysis", "national", "ex", "vivo", "produced", "determine", "determining",
    "investigate", "investigation", "prospective", "retrospective", "cohort",
}


def connect_db() -> psycopg.Connection:
    """Connect to PostgreSQL using DATABASE_URL (or PG* env vars)."""
    database_url = os.getenv("DATABASE_URL")
    if database_url:
        return psycopg.connect(database_url)
    return psycopg.connect(
        host=os.getenv("PGHOST", "localhost"),
        port=os.getenv("PGPORT", "5432"),
        user=os.getenv("PGUSER", "postgres"),
        password=os.getenv("PGPASSWORD", ""),
        dbname=os.getenv("PGDATABASE", "regitrace_db"),
    )


def ensure_matching_schema(conn: psycopg.Connection) -> None:
    """Apply additive matching schema (idempotent, never modifies existing rows)."""
    schema_sql = (BACKEND_DIR / "db" / "matching_schema.sql").read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(schema_sql)
    conn.commit()


# ---------------------------------------------------------------------------
# NCBI E-utilities client with rate limiting, retries, and failure logging
# ---------------------------------------------------------------------------
@dataclass
class FailureRecord:
    endpoint: str
    query_or_ids: str
    error_message: str
    status_code: int | None = None
    nct_id: str | None = None
    attempts: int = 1


class NcbiClient:
    """Polite, retry-capable PubMed E-utilities client."""

    def __init__(
        self,
        email: str | None = None,
        api_key: str | None = None,
        tool: str | None = None,
        max_retries: int = 5,
        on_failure: Callable[[FailureRecord], None] | None = None,
    ):
        self.email = email if email is not None else (os.getenv("NCBI_EMAIL") or "")
        self.api_key = api_key if api_key is not None else (os.getenv("NCBI_API_KEY") or "")
        self.tool = tool or os.getenv("NCBI_TOOL") or "regitrace"
        self.max_retries = max_retries
        self.min_interval = 0.12 if self.api_key else 0.38
        self.on_failure = on_failure
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": f"{self.tool}/1.0 ({self.email or 'no-email'})"})
        self._last_call = 0.0
        self.request_count = 0
        self.failed_requests = 0

    def _throttle(self) -> None:
        wait = self.min_interval - (time.monotonic() - self._last_call)
        if wait > 0:
            time.sleep(wait)
        self._last_call = time.monotonic()

    def _request(
        self,
        endpoint: str,
        params: dict[str, Any],
        use_post: bool = False,
        nct_id: str | None = None,
    ) -> requests.Response:
        payload = {k: v for k, v in params.items() if v is not None}
        payload["tool"] = self.tool
        if self.email:
            payload["email"] = self.email
        if self.api_key:
            payload["api_key"] = self.api_key

        url = f"{EUTILS_BASE}/{endpoint}"
        last_err: Exception | None = None
        last_status: int | None = None

        for attempt in range(1, self.max_retries + 1):
            self._throttle()
            self.request_count += 1
            try:
                if use_post:
                    resp = self.session.post(url, data=payload, timeout=(20, 120))
                else:
                    resp = self.session.get(url, params=payload, timeout=(20, 120))
                last_status = resp.status_code
                if resp.status_code == 429 or resp.status_code >= 500 or "API rate limit exceeded" in resp.text[:300]:
                    raise requests.HTTPError(
                        f"HTTP {resp.status_code} rate-limit/server error", response=resp
                    )
                resp.raise_for_status()
                return resp
            except (requests.RequestException, ValueError) as exc:
                last_err = exc
                if attempt < self.max_retries:
                    time.sleep(min(60, 2 ** attempt))

        self.failed_requests += 1
        summary = str(payload.get("term") or payload.get("id") or "")[:500]
        if self.on_failure:
            self.on_failure(
                FailureRecord(
                    endpoint=endpoint,
                    query_or_ids=summary,
                    error_message=str(last_err)[:1000],
                    status_code=last_status,
                    nct_id=nct_id,
                    attempts=self.max_retries,
                )
            )
        raise RuntimeError(f"NCBI {endpoint} failed after {self.max_retries} attempts: {last_err}")

    def esearch(
        self,
        term: str,
        retmax: int = 20,
        retstart: int = 0,
        sort: str | None = None,
        nct_id: str | None = None,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {
            "db": "pubmed",
            "term": term,
            "retmode": "json",
            "retmax": retmax,
            "retstart": retstart,
        }
        if sort:
            params["sort"] = sort
        resp = self._request("esearch.fcgi", params, use_post=len(term) > 1500, nct_id=nct_id)
        data = resp.json()
        res = data.get("esearchresult") or {}
        if res.get("ERROR"):
            raise RuntimeError(f"PubMed esearch error: {res['ERROR']}")
        return {
            "count": int(res.get("count") or 0),
            "idlist": [str(x) for x in (res.get("idlist") or [])],
            "querytranslation": res.get("querytranslation") or "",
        }

    def efetch_xml(
        self,
        pmids: Iterable[str],
        batch_size: int = 200,
        nct_id: str | None = None,
    ) -> list[dict[str, Any]]:
        pmid_list = [str(p).strip() for p in pmids if str(p).strip()]
        parsed_all: list[dict[str, Any]] = []
        for idx in range(0, len(pmid_list), batch_size):
            batch = pmid_list[idx : idx + batch_size]
            for attempt in range(1, self.max_retries + 1):
                try:
                    resp = self._request(
                        "efetch.fcgi",
                        {"db": "pubmed", "id": ",".join(batch), "retmode": "xml"},
                        use_post=True,
                        nct_id=nct_id,
                    )
                    parsed_all.extend(parse_pubmed_xml_set(resp.content))
                    break
                except ET.ParseError as exc:
                    if attempt == self.max_retries:
                        self.failed_requests += 1
                        if self.on_failure:
                            self.on_failure(
                                FailureRecord(
                                    endpoint="efetch.fcgi",
                                    query_or_ids=",".join(batch)[:500],
                                    error_message=f"XML parse error: {exc}",
                                    nct_id=nct_id,
                                    attempts=attempt,
                                )
                            )
                        raise
                    time.sleep(min(30, 2 ** attempt))
        return parsed_all

    def iter_clinicaltrials_si_uid_slices(
        self,
        uid_lo: int = 1,
        uid_hi: int = 50_000_000,
        max_per_slice: int = 9000,
    ):
        """Adaptively partition ClinicalTrials.gov[SI] by [uid] so every slice stays <= max_per_slice."""
        stack = [(uid_lo, uid_hi)]
        while stack:
            lo, hi = stack.pop()
            term = f"ClinicalTrials.gov[SI] AND {lo}:{hi}[uid]"
            res = self.esearch(term, retmax=max_per_slice)
            count = res["count"]
            if count == 0:
                continue
            if count <= max_per_slice or lo >= hi:
                yield f"uid:{lo}-{hi}", lo, hi, count, res["idlist"]
            else:
                mid = (lo + hi) // 2
                # Push right first so left is popped and processed in ascending order.
                stack.append((mid + 1, hi))
                stack.append((lo, mid))


# ---------------------------------------------------------------------------
# PubMed XML parsing (strict ClinicalTrials.gov DataBank validation)
# ---------------------------------------------------------------------------
def _el_text(element: ET.Element | None, path: str | None = None) -> str:
    node = element.find(path) if (element is not None and path) else element
    if node is None:
        return ""
    return "".join(node.itertext()).strip()


def extract_clinicaltrials_databank_ncts(article: ET.Element) -> list[str]:
    """Extract NCT IDs ONLY from MedlineCitation/Article/DataBankList/DataBank
    when DataBankName identifies ClinicalTrials.gov.
    """
    ncts: list[str] = []
    seen: set[str] = set()
    for databank in article.findall("./MedlineCitation/Article/DataBankList/DataBank"):
        db_name = _el_text(databank, "DataBankName").strip().lower()
        if db_name != "clinicaltrials.gov":
            continue
        for acc in databank.findall("./AccessionNumberList/AccessionNumber"):
            val = _el_text(acc).strip().upper()
            if NCT_EXACT_RE.fullmatch(val) and val not in seen:
                seen.add(val)
                ncts.append(val)
    return ncts


def parse_pub_year(pub_date_raw: str | None) -> int | None:
    if not pub_date_raw:
        return None
    m = re.search(r"\b(19\d{2}|20\d{2})\b", str(pub_date_raw))
    return int(m.group(1)) if m else None


def parse_pubmed_article_element(article: ET.Element) -> dict[str, Any] | None:
    """Parse one <PubmedArticle> XML element into a normalized dictionary."""
    medline = article.find("MedlineCitation")
    if medline is None:
        return None
    pmid = _el_text(medline, "PMID")
    art_node = medline.find("Article")
    if not pmid or art_node is None:
        return None

    title = _el_text(art_node, "ArticleTitle")

    abstract_parts: list[str] = []
    for part in art_node.findall("Abstract/AbstractText"):
        label = part.attrib.get("Label", "").strip()
        val = _el_text(part)
        if val:
            abstract_parts.append(f"{label}: {val}" if label else val)
    abstract = "\n".join(abstract_parts)

    authors: list[str] = []
    author_last_names: list[str] = []
    for author in art_node.findall("AuthorList/Author"):
        collective = _el_text(author, "CollectiveName")
        fore = _el_text(author, "ForeName")
        last = _el_text(author, "LastName")
        if collective:
            authors.append(collective)
        else:
            full = " ".join(p for p in (fore, last) if p)
            if full:
                authors.append(full)
            if last:
                author_last_names.append(last.lower())

    journal = _el_text(art_node, "Journal/Title")
    pub_date_node = art_node.find("Journal/JournalIssue/PubDate")
    pub_year_str = _el_text(pub_date_node, "Year") or _el_text(pub_date_node, "MedlineDate")
    pub_date_str = pub_year_str or _el_text(pub_date_node)
    pub_year = parse_pub_year(pub_date_str)

    doi = ""
    for item in art_node.findall("ELocationID"):
        if item.attrib.get("EIdType") == "doi":
            doi = _el_text(item)
            if doi:
                break
    if not doi:
        for item in article.findall("./PubmedData/ArticleIdList/ArticleId"):
            if item.attrib.get("IdType") == "doi":
                doi = _el_text(item)
                if doi:
                    break

    pub_types = [
        _el_text(pt)
        for pt in art_node.findall("PublicationTypeList/PublicationType")
        if _el_text(pt)
    ]
    mesh_terms = [
        _el_text(mh, "DescriptorName")
        for mh in medline.findall("MeshHeadingList/MeshHeading")
        if _el_text(mh, "DescriptorName")
    ]
    databank_ncts = extract_clinicaltrials_databank_ncts(article)
    xml_str = ET.tostring(article, encoding="unicode")

    return {
        "pmid": pmid,
        "title": title,
        "abstract": abstract,
        "authors": authors,
        "author_last_names": author_last_names,
        "journal": journal,
        "publication_date": pub_date_str,
        "pub_year": pub_year,
        "doi": doi or None,
        "publication_types": pub_types,
        "mesh_terms": mesh_terms,
        "databank_ncts": databank_ncts,
        "raw_xml": xml_str,
    }


def parse_pubmed_xml_set(xml_content: bytes | str) -> list[dict[str, Any]]:
    root = ET.fromstring(xml_content)
    out: list[dict[str, Any]] = []
    for node in root.findall(".//PubmedArticle"):
        parsed = parse_pubmed_article_element(node)
        if parsed:
            out.append(parsed)
    return out


def article_from_db_row(row: tuple[Any, ...]) -> dict[str, Any]:
    """Convert a pubmed_articles DB row into the normalized article dict."""
    pmid, title, abstract, authors, journal, publication_date, doi, raw_data = row
    if isinstance(raw_data, dict) and raw_data.get("xml"):
        try:
            elem = ET.fromstring(raw_data["xml"])
            parsed = parse_pubmed_article_element(elem)
            if parsed:
                return parsed
        except ET.ParseError:
            pass

    authors_list = authors if isinstance(authors, list) else (json.loads(authors) if authors else [])
    last_names = []
    for a in authors_list:
        parts = [p for p in re.split(r"\s+", str(a).strip()) if p]
        if parts:
            last_names.append(parts[-1].lower())

    return {
        "pmid": pmid,
        "title": title or "",
        "abstract": abstract or "",
        "authors": authors_list,
        "author_last_names": last_names,
        "journal": journal or "",
        "publication_date": publication_date or "",
        "pub_year": parse_pub_year(publication_date),
        "doi": doi,
        "publication_types": [],
        "mesh_terms": [],
        "databank_ncts": [],
        "raw_xml": None,
    }


# ---------------------------------------------------------------------------
# Database persistence helpers (non-destructive)
# ---------------------------------------------------------------------------
def log_api_failure(conn: psycopg.Connection, rec: FailureRecord, run_id: int | None = None) -> None:
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO pubmed_api_failures
                    (run_id, endpoint, nct_id, query_or_ids, status_code, error_message, attempts)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                """,
                (run_id, rec.endpoint, rec.nct_id, rec.query_or_ids, rec.status_code, rec.error_message, rec.attempts),
            )
        conn.commit()
    except Exception:
        conn.rollback()


def save_pubmed_article_if_missing(cur: psycopg.Cursor, article: dict[str, Any]) -> bool:
    """Insert into pubmed_articles without overwriting existing rows."""
    raw_payload = {"xml": article["raw_xml"]} if article.get("raw_xml") else {"source": "PubMed EFetch"}
    cur.execute(
        """
        INSERT INTO pubmed_articles
            (pmid, title, abstract, authors, journal, publication_date, doi, raw_data)
        VALUES
            (%s, %s, %s, %s::jsonb, %s, %s, %s, %s::jsonb)
        ON CONFLICT (pmid) DO NOTHING
        """,
        (
            article["pmid"],
            article.get("title") or "",
            article.get("abstract") or "",
            json.dumps(article.get("authors") or []),
            article.get("journal") or "",
            article.get("publication_date") or "",
            article.get("doi"),
            json.dumps(raw_payload),
        ),
    )
    return cur.rowcount > 0


def insert_verified_publication(
    cur: psycopg.Cursor,
    nct_id: str,
    pmid: str,
    match_method: str,
    match_confidence: float,
    reference_type: str | None,
    citation: str | None = None,
    evidence_source: str | None = None,
    evidence_details: dict[str, Any] | None = None,
) -> bool:
    """Insert verified link into trial_publications (preserving existing rows & provenance)
    and record corroborating evidence in trial_publication_evidence.
    """
    cur.execute(
        """
        INSERT INTO trial_publications
            (nct_id, pmid, match_method, match_confidence, reference_type, citation)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON CONFLICT (nct_id, pmid) DO NOTHING
        """,
        (nct_id, pmid, match_method, match_confidence, reference_type, citation),
    )
    inserted = cur.rowcount > 0

    cur.execute(
        """
        INSERT INTO trial_publication_evidence
            (nct_id, pmid, match_method, evidence_source, confidence, evidence_details)
        VALUES (%s, %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (nct_id, pmid, match_method) DO NOTHING
        """,
        (
            nct_id,
            pmid,
            match_method,
            evidence_source or match_method,
            match_confidence,
            json.dumps(evidence_details or {}),
        ),
    )
    return inserted


# ---------------------------------------------------------------------------
# Method A: Explicit ClinicalTrials.gov registry references
# ---------------------------------------------------------------------------
def run_method_a_registry_references(
    conn: psycopg.Connection,
    nct_ids: list[str] | None = None,
    record_evidence: bool = True,
) -> dict[str, int]:
    """Match trial_publication_references against pubmed_articles and insert missing verified links."""
    stats = {
        "references_checked": 0,
        "matched_in_pubmed_articles": 0,
        "new_links_added": 0,
        "already_linked": 0,
        "missing_from_pubmed_articles": 0,
    }
    where_clause = "WHERE r.nct_id = ANY(%s)" if nct_ids is not None else ""
    params: tuple[Any, ...] = (nct_ids,) if nct_ids is not None else ()

    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT
                COUNT(*),
                COUNT(*) FILTER (WHERE p.pmid IS NOT NULL),
                COUNT(*) FILTER (WHERE p.pmid IS NULL)
            FROM trial_publication_references r
            LEFT JOIN pubmed_articles p ON p.pmid = r.pmid
            {where_clause}
            """,
            params,
        )
        total_refs, matched_refs, missing_refs = cur.fetchone()
        stats["references_checked"] = int(total_refs)
        stats["matched_in_pubmed_articles"] = int(matched_refs)
        stats["missing_from_pubmed_articles"] = int(missing_refs)

        cur.execute(
            f"""
            WITH ranked AS (
                SELECT DISTINCT ON (r.nct_id, r.pmid)
                    r.nct_id,
                    r.pmid,
                    r.reference_type,
                    r.citation
                FROM trial_publication_references r
                JOIN clinical_trials c ON c.nct_id = r.nct_id
                JOIN pubmed_articles p ON p.pmid = r.pmid
                {where_clause}
                ORDER BY
                    r.nct_id,
                    r.pmid,
                    CASE r.reference_type
                        WHEN 'RESULT' THEN 1
                        WHEN 'DERIVED' THEN 2
                        WHEN 'BACKGROUND' THEN 3
                        ELSE 4
                    END
            )
            INSERT INTO trial_publications
                (nct_id, pmid, match_method, match_confidence, reference_type, citation)
            SELECT
                nct_id,
                pmid,
                'ClinicalTrials.gov registry reference',
                1.0,
                reference_type,
                citation
            FROM ranked
            ON CONFLICT (nct_id, pmid) DO NOTHING
            """,
            params,
        )
        stats["new_links_added"] = int(cur.rowcount)
        stats["already_linked"] = max(0, stats["matched_in_pubmed_articles"] - stats["new_links_added"])

        if record_evidence:
            cur.execute(
                f"""
                INSERT INTO trial_publication_evidence
                    (nct_id, pmid, match_method, evidence_source, confidence, evidence_details)
                SELECT DISTINCT ON (r.nct_id, r.pmid)
                    r.nct_id,
                    r.pmid,
                    'ClinicalTrials.gov registry reference',
                    'trial_publication_references',
                    1.0,
                    jsonb_build_object('reference_type', r.reference_type)
                FROM trial_publication_references r
                JOIN clinical_trials c ON c.nct_id = r.nct_id
                JOIN pubmed_articles p ON p.pmid = r.pmid
                {where_clause}
                ORDER BY
                    r.nct_id,
                    r.pmid,
                    CASE r.reference_type
                        WHEN 'RESULT' THEN 1
                        WHEN 'DERIVED' THEN 2
                        WHEN 'BACKGROUND' THEN 3
                        ELSE 4
                    END
                ON CONFLICT (nct_id, pmid, match_method) DO NOTHING
                """,
                params,
            )
    conn.commit()
    return stats


# ---------------------------------------------------------------------------
# Method B: PubMed Secondary Source Identifier ([SI] / DataBankList)
# ---------------------------------------------------------------------------
def _fetch_or_load_articles_by_pmids(
    conn: psycopg.Connection,
    client: NcbiClient,
    pmids: list[str],
    nct_id_ctx: str | None = None,
) -> tuple[list[dict[str, Any]], int, int]:
    """Load articles with stored XML from DB first; efetch XML only for remaining PMIDs."""
    if not pmids:
        return [], 0, 0

    unique_pmids = list(dict.fromkeys(str(p) for p in pmids))
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT pmid, title, abstract, authors, journal, publication_date, doi, raw_data
            FROM pubmed_articles
            WHERE pmid = ANY(%s)
            """,
            (unique_pmids,),
        )
        rows = {r[0]: r for r in cur.fetchall()}

    articles: list[dict[str, Any]] = []
    need_efetch: list[str] = []
    reused_from_db = 0

    for pmid in unique_pmids:
        row = rows.get(pmid)
        if row is not None and isinstance(row[7], dict) and row[7].get("xml"):
            parsed = article_from_db_row(row)
            if parsed.get("raw_xml"):
                articles.append(parsed)
                reused_from_db += 1
                continue
        need_efetch.append(pmid)

    fetched_count = 0
    if need_efetch:
        fetched = client.efetch_xml(need_efetch, batch_size=200, nct_id=nct_id_ctx)
        fetched_count = len(fetched)
        articles.extend(fetched)

    return articles, reused_from_db, fetched_count


def run_method_b_per_nct(
    conn: psycopg.Connection,
    client: NcbiClient,
    nct_ids: list[str],
) -> dict[str, Any]:
    """Search PubMed per trial using clinicaltrials.gov/<nct>[SI] and validate DataBankList XML."""
    stats: dict[str, Any] = {
        "trials_checked": 0,
        "articles_examined": 0,
        "articles_reused_from_db": 0,
        "articles_fetched_from_api": 0,
        "si_matches_validated": 0,
        "new_links_added": 0,
        "already_linked": 0,
        "per_trial": {},
    }

    with conn.cursor() as cur:
        cur.execute("SELECT nct_id FROM clinical_trials WHERE nct_id = ANY(%s)", (nct_ids,))
        known_trials = {r[0] for r in cur.fetchall()}

    for raw_nct in nct_ids:
        nct_id = raw_nct.strip().upper()
        stats["trials_checked"] += 1
        trial_info = {"pmids_returned": [], "validated_pmids": [], "new_links": 0, "already_linked": 0}
        try:
            term = f"clinicaltrials.gov/{nct_id.lower()}[SI]"
            res = client.esearch(term, retmax=1000, nct_id=nct_id)
            pmids = res["idlist"]
            trial_info["pmids_returned"] = pmids

            if not pmids:
                stats["per_trial"][nct_id] = trial_info
                continue

            articles, reused, fetched = _fetch_or_load_articles_by_pmids(conn, client, pmids, nct_id_ctx=nct_id)
            stats["articles_examined"] += len(articles)
            stats["articles_reused_from_db"] += reused
            stats["articles_fetched_from_api"] += fetched

            with conn.cursor() as cur:
                for art in articles:
                    extracted = art.get("databank_ncts") or []
                    if nct_id not in extracted:
                        continue
                    stats["si_matches_validated"] += 1
                    trial_info["validated_pmids"].append(art["pmid"])

                    save_pubmed_article_if_missing(cur, art)
                    if nct_id not in known_trials:
                        continue

                    inserted = insert_verified_publication(
                        cur,
                        nct_id=nct_id,
                        pmid=art["pmid"],
                        match_method="PubMed DataBankList ClinicalTrials.gov accession",
                        match_confidence=1.0,
                        reference_type="PUBMED_REGISTRY_LINK",
                        evidence_source="pubmed_databank_si",
                        evidence_details={
                            "search_query": term,
                            "databank_name": "ClinicalTrials.gov",
                            "extracted_ncts": extracted,
                        },
                    )
                    if inserted:
                        stats["new_links_added"] += 1
                        trial_info["new_links"] += 1
                    else:
                        stats["already_linked"] += 1
                        trial_info["already_linked"] += 1
            conn.commit()
        except Exception as exc:
            conn.rollback()
            trial_info["error"] = str(exc)
        stats["per_trial"][nct_id] = trial_info

    return stats


def run_method_b_bulk_si(
    conn: psycopg.Connection,
    client: NcbiClient,
    resume: bool = True,
    max_slices: int | None = None,
    uid_lo: int = 1,
    uid_hi: int = 50_000_000,
) -> dict[str, Any]:
    """Harvest ClinicalTrials.gov[SI] across PubMed in [uid] slices and map to clinical_trials."""
    stats = {
        "slices_processed": 0,
        "slices_skipped_completed": 0,
        "articles_examined": 0,
        "articles_reused_from_db": 0,
        "articles_fetched_from_api": 0,
        "si_links_discovered": 0,
        "new_links_added": 0,
        "already_linked": 0,
        "unmatched_ncts_not_in_db": 0,
    }

    completed_slices: set[str] = set()
    if resume:
        with conn.cursor() as cur:
            cur.execute("SELECT slice_key FROM pubmed_si_sync_state WHERE status = 'COMPLETED'")
            completed_slices = {r[0] for r in cur.fetchall()}

    for slice_key, lo, hi, count, pmids in client.iter_clinicaltrials_si_uid_slices(uid_lo=uid_lo, uid_hi=uid_hi):
        if slice_key in completed_slices:
            stats["slices_skipped_completed"] += 1
            continue

        if max_slices is not None and stats["slices_processed"] >= max_slices:
            break

        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO pubmed_si_sync_state (slice_key, uid_lo, uid_hi, pubmed_count, status)
                VALUES (%s, %s, %s, %s, 'IN_PROGRESS')
                ON CONFLICT (slice_key) DO UPDATE SET
                    pubmed_count = EXCLUDED.pubmed_count,
                    status = 'IN_PROGRESS',
                    updated_at = NOW()
                """,
                (slice_key, lo, hi, count),
            )
        conn.commit()

        slice_new_links = 0
        try:
            articles, reused, fetched = _fetch_or_load_articles_by_pmids(conn, client, pmids)
            stats["articles_examined"] += len(articles)
            stats["articles_reused_from_db"] += reused
            stats["articles_fetched_from_api"] += fetched

            candidate_ncts = sorted(
                {nct for art in articles for nct in (art.get("databank_ncts") or [])}
            )
            with conn.cursor() as cur:
                known_ncts: set[str] = set()
                if candidate_ncts:
                    cur.execute("SELECT nct_id FROM clinical_trials WHERE nct_id = ANY(%s)", (candidate_ncts,))
                    known_ncts = {r[0] for r in cur.fetchall()}

                for art in articles:
                    extracted = art.get("databank_ncts") or []
                    if not extracted:
                        continue
                    save_pubmed_article_if_missing(cur, art)
                    for nct_id in extracted:
                        stats["si_links_discovered"] += 1
                        if nct_id not in known_ncts:
                            stats["unmatched_ncts_not_in_db"] += 1
                            continue
                        inserted = insert_verified_publication(
                            cur,
                            nct_id=nct_id,
                            pmid=art["pmid"],
                            match_method="PubMed DataBankList ClinicalTrials.gov accession",
                            match_confidence=1.0,
                            reference_type="PUBMED_REGISTRY_LINK",
                            evidence_source="pubmed_databank_si_bulk",
                            evidence_details={
                                "slice_key": slice_key,
                                "databank_name": "ClinicalTrials.gov",
                                "extracted_ncts": extracted,
                            },
                        )
                        if inserted:
                            stats["new_links_added"] += 1
                            slice_new_links += 1
                        else:
                            stats["already_linked"] += 1

                cur.execute(
                    """
                    UPDATE pubmed_si_sync_state
                    SET status = 'COMPLETED',
                        processed_count = %s,
                        links_added = %s,
                        last_error = NULL,
                        updated_at = NOW()
                    WHERE slice_key = %s
                    """,
                    (len(articles), slice_new_links, slice_key),
                )
            conn.commit()
            stats["slices_processed"] += 1
        except Exception as exc:
            conn.rollback()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    UPDATE pubmed_si_sync_state
                    SET status = 'FAILED',
                        last_error = %s,
                        updated_at = NOW()
                    WHERE slice_key = %s
                    """,
                    (str(exc)[:1000], slice_key),
                )
            conn.commit()
            raise

    return stats


# ---------------------------------------------------------------------------
# Method C & D: Trial metadata extraction, query building, & evidence scoring
# ---------------------------------------------------------------------------
def _extract_year(date_struct: dict[str, Any] | None) -> int | None:
    if not isinstance(date_struct, dict):
        return None
    return parse_pub_year(date_struct.get("date"))


def _extract_last_name(full_name: str) -> str | None:
    cleaned = re.split(r",", full_name or "")[0].strip()
    parts = [
        p
        for p in re.split(r"\s+", cleaned)
        if p and not re.fullmatch(r"(M\.?D\.?|Ph\.?D\.?|Dr\.?|Prof\.?|MPH|RN|BS|MS)", p, re.IGNORECASE)
    ]
    if not parts:
        return None
    last = re.sub(r"[^A-Za-z-]", "", parts[-1])
    return last if len(last) >= 2 else None


def extract_trial_profile(nct_id: str, title: str | None, raw_data: dict[str, Any] | None) -> dict[str, Any]:
    """Extract structured trial metadata from clinical_trials.raw_data for discovery & scoring."""
    raw = raw_data if isinstance(raw_data, dict) else {}
    proto = raw.get("protocolSection") or {}
    ident = proto.get("identificationModule") or {}
    conds_mod = proto.get("conditionsModule") or {}
    arms_mod = proto.get("armsInterventionsModule") or {}
    contacts_mod = proto.get("contactsLocationsModule") or {}
    status_mod = proto.get("statusModule") or {}
    design_mod = proto.get("designModule") or {}
    elig_mod = proto.get("eligibilityModule") or {}

    brief_title = ident.get("briefTitle") or title or ""
    official_title = ident.get("officialTitle") or ""
    acronym = ident.get("acronym") or ""

    secondary_ids: list[str] = []
    org_id = (ident.get("orgStudyIdInfo") or {}).get("id")
    if org_id and len(str(org_id).strip()) >= 5:
        secondary_ids.append(str(org_id).strip())
    for sid in ident.get("secondaryIdInfos") or []:
        val = (sid or {}).get("id")
        if val and len(str(val).strip()) >= 5:
            secondary_ids.append(str(val).strip())

    conditions = [str(c).strip() for c in (conds_mod.get("conditions") or []) if str(c).strip()]

    interventions: list[str] = []
    for item in arms_mod.get("interventions") or []:
        if not isinstance(item, dict):
            continue
        if item.get("name"):
            interventions.append(str(item["name"]).strip())
        for alt in item.get("otherNames") or []:
            if alt:
                interventions.append(str(alt).strip())

    investigator_names: list[str] = []
    investigator_last_names: list[str] = []
    for off in contacts_mod.get("overallOfficials") or []:
        if isinstance(off, dict) and off.get("name"):
            investigator_names.append(off["name"])
            ln = _extract_last_name(off["name"])
            if ln and ln.lower() not in {x.lower() for x in investigator_last_names}:
                investigator_last_names.append(ln)
    for loc in contacts_mod.get("locations") or []:
        for inv in (loc or {}).get("investigators") or []:
            if isinstance(inv, dict) and inv.get("name"):
                investigator_names.append(inv["name"])
                ln = _extract_last_name(inv["name"])
                if ln and ln.lower() not in {x.lower() for x in investigator_last_names}:
                    investigator_last_names.append(ln)

    design_info = design_mod.get("designInfo") or {}
    masking = (design_info.get("maskingInfo") or {}).get("masking")

    return {
        "nct_id": nct_id.upper(),
        "brief_title": brief_title,
        "official_title": official_title,
        "acronym": acronym.strip(),
        "secondary_ids": list(dict.fromkeys(secondary_ids)),
        "conditions": conditions,
        "interventions": list(dict.fromkeys(interventions)),
        "investigator_names": list(dict.fromkeys(investigator_names)),
        "investigator_last_names": investigator_last_names,
        "start_year": _extract_year(status_mod.get("startDateStruct")),
        "primary_completion_year": _extract_year(status_mod.get("primaryCompletionDateStruct")),
        "completion_year": _extract_year(status_mod.get("completionDateStruct")),
        "first_post_year": _extract_year(status_mod.get("studyFirstPostDateStruct")),
        "study_type": design_mod.get("studyType"),
        "phases": design_mod.get("phases") or [],
        "allocation": design_info.get("allocation"),
        "masking": masking,
        "sex": elig_mod.get("sex"),
        "min_age": elig_mod.get("minimumAge"),
        "max_age": elig_mod.get("maximumAge"),
    }


def tokenize_meaningful(text: str | None) -> list[str]:
    tokens = re.findall(r"[A-Za-z][A-Za-z0-9-]{2,}", text or "")
    out: list[str] = []
    seen: set[str] = set()
    for tok in tokens:
        low = tok.lower()
        if low in TITLE_STOPWORDS or low in seen:
            continue
        seen.add(low)
        out.append(tok)
    return out


def compute_text_similarity(text_a: str | None, text_b: str | None) -> dict[str, Any]:
    """Deterministic lexical similarity between a trial title and an article title."""
    a_clean = re.sub(r"[^a-z0-9\s]", " ", (text_a or "").lower()).strip()
    b_clean = re.sub(r"[^a-z0-9\s]", " ", (text_b or "").lower()).strip()
    a_clean = re.sub(r"\s+", " ", a_clean)
    b_clean = re.sub(r"\s+", " ", b_clean)

    toks_a = {t.lower() for t in tokenize_meaningful(text_a)}
    toks_b = {t.lower() for t in tokenize_meaningful(text_b)}
    matched = sorted(toks_a & toks_b)
    union = toks_a | toks_b

    jaccard = (len(matched) / len(union)) if union else 0.0
    containment = (len(matched) / len(toks_a)) if toks_a else 0.0
    seq_ratio = SequenceMatcher(None, a_clean, b_clean).ratio() if (a_clean and b_clean) else 0.0
    combined = round(0.50 * jaccard + 0.30 * containment + 0.20 * seq_ratio, 4)

    return {
        "jaccard": round(jaccard, 4),
        "containment": round(containment, 4),
        "sequence_ratio": round(seq_ratio, 4),
        "combined": combined,
        "matched_tokens": matched,
    }


def build_title_search_queries(profile: dict[str, Any]) -> list[tuple[str, str]]:
    """Build ordered, high-signal PubMed Title/Abstract (+ author/date) queries."""
    queries: list[tuple[str, str]] = []
    title_terms = tokenize_meaningful(f"{profile['brief_title']} {profile['official_title']}")
    cond_terms = tokenize_meaningful(" ".join(profile["conditions"]))
    interv_terms = tokenize_meaningful(" ".join(profile["interventions"]))

    # Optional date window only as a refinement query when core queries are noisy
    anchor_start = profile.get("start_year") or profile.get("first_post_year")
    anchor_end = profile.get("completion_year") or profile.get("primary_completion_year")

    if profile["investigator_last_names"] and len(title_terms) >= 2:
        pi = profile["investigator_last_names"][0]
        q_pi = f"{pi}[Author] AND " + " AND ".join(f"{t}[Title/Abstract]" for t in title_terms[:3])
        queries.append(("pi_title", q_pi))

    if profile["acronym"] and len(profile["acronym"]) >= 4 and re.search(r"[A-Za-z]", profile["acronym"]):
        ctx = cond_terms[:2] or title_terms[:2]
        if ctx:
            queries.append(
                ("acronym_context", f"{profile['acronym']}[Title/Abstract] AND " + " AND ".join(f"{t}[Title/Abstract]" for t in ctx))
            )

    if len(title_terms) >= 3:
        q5 = " AND ".join(f"{t}[Title/Abstract]" for t in title_terms[:5])
        if anchor_start and anchor_end:
            y_lo = max(1975, anchor_start - 1)
            y_hi = min(2030, anchor_end + 8)
            queries.append(("title_core_5_dated", f"({q5}) AND {y_lo}:{y_hi}[dp]"))
        queries.append(("title_core_5", q5))

    if profile["conditions"] and interv_terms:
        cond0 = profile["conditions"][0]
        if len(cond0.split()) <= 4:
            c_part = f'"{cond0}"[Title/Abstract]'
        else:
            c_part = " AND ".join(f"{t}[Title/Abstract]" for t in cond_terms[:3])
        i_part = " AND ".join(f"{t}[Title/Abstract]" for t in interv_terms[:3])
        if c_part and i_part:
            queries.append(("condition_intervention", f"({c_part}) AND ({i_part})"))

    if len(title_terms) >= 3:
        q3 = " AND ".join(f"{t}[Title/Abstract]" for t in title_terms[:3])
        if anchor_start:
            y_lo = max(1975, anchor_start - 1)
            y_hi = min(2030, (anchor_end + 8) if anchor_end else (anchor_start + 12))
            queries.append(("title_core_3_dated", f"({q3}) AND {y_lo}:{y_hi}[dp]"))
        else:
            queries.append(("title_core_3", q3))

    return queries


def _match_terms_in_corpus(items: list[str], corpus_lower: str) -> list[str]:
    matched: list[str] = []
    for item in items:
        item_low = item.lower().strip()
        if not item_low:
            continue
        if len(item_low) >= 4 and item_low in corpus_lower:
            matched.append(item)
            continue
        toks = [t.lower() for t in tokenize_meaningful(item)]
        if toks and all(re.search(rf"\b{re.escape(t)}\b", corpus_lower) for t in toks[:3]):
            matched.append(item)
    return list(dict.fromkeys(matched))


def score_candidate_evidence(
    profile: dict[str, Any],
    article: dict[str, Any],
    registry_ref_type: str | None = None,
    discovery_query: str | None = None,
) -> dict[str, Any]:
    """Compute transparent, non-fabricated evidence score and full breakdown."""
    nct_id = profile["nct_id"].upper()
    art_title = article.get("title") or ""
    art_abstract = article.get("abstract") or ""
    mesh_str = " ".join(article.get("mesh_terms") or [])
    corpus_lower = f"{art_title}\n{art_abstract}\n{mesh_str}".lower()

    breakdown: dict[str, float] = {}
    signals: list[str] = []

    # 1. Structured PubMed DataBankList [SI] NCT match
    databank_ncts = [n.upper() for n in (article.get("databank_ncts") or [])]
    si_match = nct_id in databank_ncts
    if si_match:
        breakdown["structured_si_nct"] = 0.55
        signals.append(f"Structured PubMed DataBankList ClinicalTrials.gov accession {nct_id}")

    # 2. Explicit registry reference
    if registry_ref_type:
        breakdown["registry_reference"] = 0.55
        signals.append(f"ClinicalTrials.gov registry reference ({registry_ref_type})")

    # 3. NCT ID mentioned in title or abstract
    title_ncts = {m.upper() for m in NCT_RE.findall(art_title)}
    abs_ncts = {m.upper() for m in NCT_RE.findall(art_abstract)}
    all_text_ncts = title_ncts | abs_ncts
    nct_in_text = nct_id in all_text_ncts
    other_ncts = sorted((all_text_ncts | set(databank_ncts)) - {nct_id})

    if nct_in_text:
        breakdown["nct_in_title_or_abstract"] = 0.40
        where = "title" if nct_id in title_ncts else "abstract"
        signals.append(f"Exact {nct_id} found in article {where}")
    elif other_ncts and not si_match and not registry_ref_type:
        breakdown["conflicting_nct_penalty"] = -0.25
        signals.append(f"Different NCT identifier(s) found in article: {', '.join(other_ncts[:3])}")

    # 4. Acronym or secondary/org study ID
    matched_secondary: list[str] = []
    if profile["acronym"] and len(profile["acronym"]) >= 4:
        if re.search(rf"\b{re.escape(profile['acronym'])}\b", f"{art_title}\n{art_abstract}", re.IGNORECASE):
            matched_secondary.append(profile["acronym"])
    for sid in profile["secondary_ids"]:
        if re.search(rf"\b{re.escape(sid)}\b", f"{art_title}\n{art_abstract}", re.IGNORECASE):
            matched_secondary.append(sid)
    if matched_secondary:
        breakdown["trial_identifier_or_acronym"] = 0.15
        signals.append(f"Trial identifier/acronym matched: {', '.join(matched_secondary)}")

    # 5. Title similarity (best of briefTitle & officialTitle)
    sim_brief = compute_text_similarity(profile["brief_title"], art_title)
    sim_off = compute_text_similarity(profile["official_title"], art_title) if profile["official_title"] else None
    best_title_sim = sim_off if (sim_off and sim_off["combined"] > sim_brief["combined"]) else sim_brief
    if best_title_sim["combined"] > 0:
        title_pts = round(0.25 * best_title_sim["combined"], 4)
        breakdown["title_similarity"] = title_pts
        if best_title_sim["matched_tokens"]:
            signals.append(
                f"Title similarity {best_title_sim['combined']:.2f} (tokens: {', '.join(best_title_sim['matched_tokens'][:6])})"
            )

    # 6. Condition & intervention matches
    matched_conditions = _match_terms_in_corpus(profile["conditions"], corpus_lower)
    if matched_conditions:
        cond_pts = round(min(0.10, 0.06 + 0.04 * (len(matched_conditions) / max(1, len(profile["conditions"])))), 4)
        breakdown["condition_match"] = cond_pts
        signals.append(f"Condition matched: {', '.join(matched_conditions[:3])}")

    matched_interventions = _match_terms_in_corpus(profile["interventions"], corpus_lower)
    if matched_interventions:
        int_pts = round(min(0.12, 0.07 + 0.05 * (len(matched_interventions) / max(1, len(profile["interventions"])))), 4)
        breakdown["intervention_match"] = int_pts
        signals.append(f"Intervention matched: {', '.join(matched_interventions[:3])}")

    # 7. Investigator / Author overlap
    art_authors_lower = {ln.lower() for ln in (article.get("author_last_names") or [])}
    matched_authors = [
        ln for ln in profile["investigator_last_names"] if ln.lower() in art_authors_lower
    ]
    if matched_authors:
        auth_pts = 0.15 if len(matched_authors) >= 2 else 0.12
        breakdown["author_investigator_match"] = auth_pts
        signals.append(f"Investigator/author last name matched: {', '.join(matched_authors)}")

    # 8. Study date alignment
    pub_year = article.get("pub_year")
    anchor_start = profile.get("start_year") or profile.get("first_post_year")
    anchor_end = profile.get("completion_year") or profile.get("primary_completion_year")
    date_status = "unknown"
    if pub_year and anchor_start:
        if pub_year < anchor_start - 2:
            breakdown["study_date_alignment"] = -0.10
            date_status = f"published_before_start ({pub_year} < {anchor_start})"
        elif anchor_end and pub_year > anchor_end + 12:
            breakdown["study_date_alignment"] = -0.05
            date_status = f"published_long_after_completion ({pub_year} > {anchor_end})"
        elif anchor_start <= pub_year <= (anchor_end + 6 if anchor_end else anchor_start + 10):
            breakdown["study_date_alignment"] = 0.08
            date_status = f"consistent ({pub_year})"
            signals.append(f"Publication year {pub_year} aligns with trial timeline")
        else:
            date_status = f"plausible ({pub_year})"

    # 9. Trial design & population alignment
    pub_types_low = " ".join(article.get("publication_types") or []).lower()
    design_matches: list[str] = []
    if profile.get("allocation") == "RANDOMIZED" and (
        "randomized" in pub_types_low or "randomised" in corpus_lower or "randomized" in corpus_lower
    ):
        design_matches.append("randomized")
    if profile.get("masking") in ("DOUBLE", "TRIPLE", "QUADRUPLE") and (
        "double-blind" in corpus_lower or "double blind" in corpus_lower
    ):
        design_matches.append("double-blind")
    if profile.get("study_type") == "OBSERVATIONAL" and (
        "observational" in pub_types_low or "cohort" in corpus_lower or "case-control" in corpus_lower
    ):
        design_matches.append("observational")
    if design_matches:
        breakdown["trial_design_alignment"] = round(min(0.05, 0.025 * len(design_matches)), 4)
        signals.append(f"Trial design aligned: {', '.join(design_matches)}")

    pop_matches: list[str] = []
    if profile.get("sex") == "FEMALE" and re.search(r"\b(women|female|postmenopausal|pregnant)\b", corpus_lower):
        pop_matches.append("female")
    elif profile.get("sex") == "MALE" and re.search(r"\b(men|male)\b", corpus_lower):
        pop_matches.append("male")
    if pop_matches:
        breakdown["population_alignment"] = 0.04
        signals.append(f"Study population aligned: {', '.join(pop_matches)}")

    total_score = round(max(0.0, min(1.0, sum(breakdown.values()))), 4)

    # Initial candidate status (NEVER auto-promoted to Verified!)
    if other_ncts and not nct_in_text and not si_match and not registry_ref_type:
        initial_status = "Inconclusive"
    elif total_score >= 0.20:
        initial_status = "Pending Review"
    elif total_score >= 0.12 and (matched_conditions or matched_interventions or matched_authors):
        initial_status = "Pending Review"
    else:
        initial_status = "Inconclusive"

    evidence_details = {
        "matched_signals": signals,
        "score_breakdown": breakdown,
        "title_similarity": best_title_sim,
        "nct_evidence": {
            "structured_si": si_match,
            "registry_reference": bool(registry_ref_type),
            "registry_ref_type": registry_ref_type,
            "in_title_or_abstract": nct_in_text,
            "other_ncts_found": other_ncts,
        },
        "metadata_evidence": {
            "matched_conditions": matched_conditions,
            "matched_interventions": matched_interventions,
            "matched_authors": matched_authors,
            "secondary_ids_matched": matched_secondary,
            "date_alignment": date_status,
            "design_alignment": design_matches,
            "population_alignment": pop_matches,
        },
        "discovery_query": discovery_query,
    }

    return {
        "nct_id": nct_id,
        "pmid": article["pmid"],
        "trial_title": profile["brief_title"],
        "article_title": art_title,
        "similarity_score": total_score,
        "candidate_status": initial_status,
        "evidence_details": evidence_details,
    }


def discover_candidates_for_trials(
    conn: psycopg.Connection,
    client: NcbiClient,
    nct_ids: list[str],
    max_results_per_query: int = 10,
    max_candidates_per_trial: int = 15,
    min_score_to_store: float = 0.08,
) -> dict[str, Any]:
    """Run Method C + Method D for a list of NCT IDs and store candidates in pubmed_title_match_candidates."""
    stats: dict[str, Any] = {
        "trials_checked": 0,
        "articles_examined": 0,
        "articles_reused_from_db": 0,
        "articles_fetched_from_api": 0,
        "candidates_discovered": 0,
        "candidates_pending_review": 0,
        "candidates_inconclusive": 0,
        "per_trial": {},
    }

    with conn.cursor() as cur:
        cur.execute(
            "SELECT nct_id, title, raw_data FROM clinical_trials WHERE nct_id = ANY(%s)",
            (nct_ids,),
        )
        trial_rows = {r[0]: (r[1], r[2]) for r in cur.fetchall()}

        cur.execute(
            "SELECT nct_id, pmid, reference_type FROM trial_publication_references WHERE nct_id = ANY(%s)",
            (nct_ids,),
        )
        ref_map: dict[tuple[str, str], str] = {(r[0], r[1]): r[2] for r in cur.fetchall()}

        cur.execute(
            "SELECT nct_id, pmid FROM trial_publications WHERE nct_id = ANY(%s)",
            (nct_ids,),
        )
        existing_links = {(r[0], r[1]) for r in cur.fetchall()}

    for raw_nct in nct_ids:
        nct_id = raw_nct.strip().upper()
        if nct_id not in trial_rows:
            stats["per_trial"][nct_id] = {"error": "not_in_clinical_trials"}
            continue

        stats["trials_checked"] += 1
        title, raw_data = trial_rows[nct_id]
        profile = extract_trial_profile(nct_id, title, raw_data)
        queries = build_title_search_queries(profile)

        pmid_to_query: dict[str, str] = {}
        queries_run: list[dict[str, Any]] = []

        try:
            for qname, qtext in queries:
                res = client.esearch(qtext, retmax=max_results_per_query, sort="relevance", nct_id=nct_id)
                queries_run.append({"tier": qname, "query": qtext, "count": res["count"], "ids": res["idlist"]})
                for pmid in res["idlist"]:
                    if pmid not in pmid_to_query and len(pmid_to_query) < max_candidates_per_trial:
                        pmid_to_query[pmid] = f"{qname}: {qtext}"
                # Stop after getting a focused hit set (1..50 hits in PubMed) unless we have < 3 candidates
                if 1 <= res["count"] <= 50 and len(pmid_to_query) >= 3:
                    break

            candidate_pmids = list(pmid_to_query.keys())
            articles, reused, fetched = _fetch_or_load_articles_by_pmids(
                conn, client, candidate_pmids, nct_id_ctx=nct_id
            )
            stats["articles_examined"] += len(articles)
            stats["articles_reused_from_db"] += reused
            stats["articles_fetched_from_api"] += fetched

            scored_list: list[dict[str, Any]] = []
            with conn.cursor() as cur:
                for art in articles:
                    save_pubmed_article_if_missing(cur, art)
                    scored = score_candidate_evidence(
                        profile,
                        art,
                        registry_ref_type=ref_map.get((nct_id, art["pmid"])),
                        discovery_query=pmid_to_query.get(art["pmid"]),
                    )
                    scored["evidence_details"]["already_in_trial_publications"] = (
                        nct_id,
                        art["pmid"],
                    ) in existing_links

                    if scored["similarity_score"] < min_score_to_store:
                        continue

                    cur.execute(
                        """
                        INSERT INTO pubmed_title_match_candidates
                            (nct_id, pmid, trial_title, article_title, match_method,
                             similarity_score, evidence_details, candidate_status, review_status)
                        VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, 'Unreviewed')
                        ON CONFLICT (nct_id, pmid) DO UPDATE SET
                            trial_title = EXCLUDED.trial_title,
                            article_title = EXCLUDED.article_title,
                            match_method = EXCLUDED.match_method,
                            similarity_score = EXCLUDED.similarity_score,
                            evidence_details = EXCLUDED.evidence_details,
                            candidate_status = CASE
                                WHEN pubmed_title_match_candidates.candidate_status IN ('Verified', 'Rejected')
                                    THEN pubmed_title_match_candidates.candidate_status
                                ELSE EXCLUDED.candidate_status
                            END,
                            updated_at = NOW()
                        """,
                        (
                            scored["nct_id"],
                            scored["pmid"],
                            scored["trial_title"],
                            scored["article_title"],
                            "PubMed title and metadata discovery",
                            scored["similarity_score"],
                            json.dumps(scored["evidence_details"]),
                            scored["candidate_status"],
                        ),
                    )
                    scored_list.append(scored)
                    stats["candidates_discovered"] += 1
                    if scored["candidate_status"] == "Pending Review":
                        stats["candidates_pending_review"] += 1
                    elif scored["candidate_status"] == "Inconclusive":
                        stats["candidates_inconclusive"] += 1

                cur.execute(
                    """
                    INSERT INTO pubmed_title_discovery_progress
                        (nct_id, status, candidates_found, query_used, last_error, searched_at)
                    VALUES (%s, 'COMPLETED', %s, %s, NULL, NOW())
                    ON CONFLICT (nct_id) DO UPDATE SET
                        status = 'COMPLETED',
                        candidates_found = EXCLUDED.candidates_found,
                        query_used = EXCLUDED.query_used,
                        last_error = NULL,
                        searched_at = NOW()
                    """,
                    (nct_id, len(scored_list), queries_run[0]["query"] if queries_run else None),
                )
            conn.commit()
            scored_list.sort(key=lambda x: x["similarity_score"], reverse=True)
            stats["per_trial"][nct_id] = {
                "queries_run": queries_run,
                "candidates": scored_list,
            }
        except Exception as exc:
            conn.rollback()
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO pubmed_title_discovery_progress
                        (nct_id, status, candidates_found, last_error, searched_at)
                    VALUES (%s, 'FAILED', 0, %s, NOW())
                    ON CONFLICT (nct_id) DO UPDATE SET
                        status = 'FAILED',
                        last_error = EXCLUDED.last_error,
                        searched_at = NOW()
                    """,
                    (nct_id, str(exc)[:1000]),
                )
            conn.commit()
            stats["per_trial"][nct_id] = {"queries_run": queries_run, "error": str(exc)}

    return stats


def review_candidate(
    conn: psycopg.Connection,
    candidate_id: int,
    decision: str,
    reviewer: str,
    notes: str | None = None,
    promote_verified: bool = True,
) -> dict[str, Any]:
    """Record a human review decision and (only if Verified) promote to trial_publications."""
    if decision not in ("Pending Review", "Verified", "Rejected", "Inconclusive"):
        raise ValueError(f"Invalid decision: {decision}")

    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE pubmed_title_match_candidates
            SET candidate_status = %s,
                review_status = %s,
                reviewer_notes = COALESCE(%s, reviewer_notes),
                reviewed_by = %s,
                reviewed_at = NOW(),
                updated_at = NOW()
            WHERE id = %s
            RETURNING nct_id, pmid, similarity_score, evidence_details
            """,
            (decision, decision, notes, reviewer, candidate_id),
        )
        row = cur.fetchone()
        if not row:
            raise ValueError(f"Candidate id {candidate_id} not found")
        nct_id, pmid, score, details = row

        promoted = False
        if decision == "Verified" and promote_verified:
            promoted = insert_verified_publication(
                cur,
                nct_id=nct_id,
                pmid=pmid,
                match_method="Human-verified candidate match",
                match_confidence=float(score),
                reference_type="HUMAN_VERIFIED",
                evidence_source="pubmed_title_match_candidates",
                evidence_details={"candidate_id": candidate_id, "reviewed_by": reviewer, "details": details},
            )
    conn.commit()
    return {"candidate_id": candidate_id, "nct_id": nct_id, "pmid": pmid, "decision": decision, "promoted": promoted}


def generate_database_report(conn: psycopg.Connection) -> dict[str, Any]:
    """Query current verified connection and unverified candidate counts for Section 7 reporting."""
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM clinical_trials")
        total_trials = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM pubmed_articles")
        total_articles = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*), COUNT(DISTINCT nct_id) FROM trial_publications")
        total_verified_links, distinct_connected_trials = cur.fetchone()
        cur.execute("SELECT match_method, COUNT(*) FROM trial_publications GROUP BY 1 ORDER BY 2 DESC")
        links_by_method = {r[0] or "unknown": int(r[1]) for r in cur.fetchall()}
        cur.execute("SELECT COUNT(*) FROM trial_publication_references")
        total_registry_refs = cur.fetchone()[0]
        cur.execute("SELECT candidate_status, COUNT(*) FROM pubmed_title_match_candidates GROUP BY 1")
        cand_by_status = {r[0]: int(r[1]) for r in cur.fetchall()}
        cur.execute("SELECT COUNT(*) FROM pubmed_api_failures WHERE NOT resolved")
        unresolved_api_failures = cur.fetchone()[0]

    return {
        "total_trials": int(total_trials),
        "total_pubmed_articles": int(total_articles),
        "trials_without_verified_links": int(total_trials - distinct_connected_trials),
        "verified_connections_total": int(total_verified_links),
        "distinct_connected_trials": int(distinct_connected_trials),
        "verified_connections_by_method": links_by_method,
        "registry_references_total": int(total_registry_refs),
        "candidates_total": sum(cand_by_status.values()),
        "candidates_by_status": cand_by_status,
        "unresolved_api_failures": int(unresolved_api_failures),
    }
