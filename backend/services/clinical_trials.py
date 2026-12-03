"""ClinicalTrials.gov API v2 client.

iter_pages / iter_studies : page through any search, up to the whole registry
parse_study               : turn one raw study record into the flat shape RegiTrace stores

No API key is needed. The service allows roughly 50 requests per minute per IP, so this
module waits between calls and backs off when told to slow down.
"""
import time
from datetime import date

import requests

BASE_URL = "https://clinicaltrials.gov/api/v2/studies"
MAX_PAGE_SIZE = 1000                 # the API never returns more than 1000 studies per page
SECONDS_BETWEEN_CALLS = 1.3          # about 46 requests per minute
HEADERS = {"User-Agent": "RegiTrace-student-project/1.0", "Accept": "application/json"}

_session = requests.Session()
_session.headers.update(HEADERS)
_last_call = 0.0


def _get(url, params=None, retries=5):
    """GET with a polite delay, retries and backoff. Returns parsed JSON."""
    global _last_call
    for attempt in range(retries):
        wait = SECONDS_BETWEEN_CALLS - (time.time() - _last_call)
        if wait > 0:
            time.sleep(wait)
        _last_call = time.time()
        try:
            resp = _session.get(url, params=params, timeout=120)
        except requests.RequestException:
            if attempt == retries - 1:
                raise
            time.sleep(5 * (attempt + 1))
            continue
        if resp.status_code == 429 or resp.status_code >= 500:
            try:
                delay = int(resp.headers.get("Retry-After", ""))
            except ValueError:
                delay = 60 if resp.status_code == 429 else 10 * (attempt + 1)
            print(f"  (server said {resp.status_code}, waiting {delay}s)")
            time.sleep(delay)
            continue
        resp.raise_for_status()
        return resp.json()
    raise RuntimeError("ClinicalTrials.gov kept failing after several retries")


def _query_params(condition=None, term=None, status=None):
    params = {}
    if condition:
        params["query.cond"] = condition
    if term:
        params["query.term"] = term
    if status:
        params["filter.overallStatus"] = status
    return params


def count_studies(condition=None, term=None, status=None):
    """How many studies match (no records downloaded)."""
    params = _query_params(condition, term, status)
    params.update({"pageSize": 1, "countTotal": "true"})
    return _get(BASE_URL, params).get("totalCount", 0)


def fetch_study(nct_id):
    """One study by NCT ID, as the raw API record."""
    return _get(f"{BASE_URL}/{nct_id}")


def iter_pages(condition=None, term=None, status=None, page_size=MAX_PAGE_SIZE, start_token=None):
    """Yield (studies, next_token) one page at a time until the API stops giving a next token."""
    params = _query_params(condition, term, status)
    params["pageSize"] = max(1, min(page_size, MAX_PAGE_SIZE))
    token, seen = start_token, set()
    while True:
        if token:
            params["pageToken"] = token
        data = _get(BASE_URL, params)
        studies = data.get("studies") or []
        next_token = data.get("nextPageToken")
        yield studies, next_token
        if not next_token or next_token in seen or not studies:
            return
        seen.add(next_token)
        token = next_token


def iter_studies(condition=None, term=None, status=None, max_records=None, page_size=MAX_PAGE_SIZE):
    """Yield raw study records one by one. max_records=None means everything that matches."""
    count = 0
    size = page_size if max_records is None else min(page_size, max_records)
    for studies, _ in iter_pages(condition, term, status, size):
        for study in studies:
            yield study
            count += 1
            if max_records is not None and count >= max_records:
                return


# ----------------------------------------------------------------------------- parsing
def _g(obj, *keys, default=None):
    """Safe nested lookup: _g(d, 'a', 'b') is d['a']['b'] or default."""
    for key in keys:
        if not isinstance(obj, dict):
            return default
        obj = obj.get(key)
        if obj is None:
            return default
    return obj


def norm_date(value):
    """'2021-03' -> '2021-03-01', '2021-03-15' -> '2021-03-15', anything odd -> None."""
    if not value:
        return None
    try:
        parts = [int(p) for p in str(value).split("-")]
        return date(parts[0], parts[1] if len(parts) > 1 else 1, parts[2] if len(parts) > 2 else 1).isoformat()
    except (ValueError, IndexError):
        return None


def parse_study(study):
    """Flatten one raw study record. Missing pieces become None or empty lists, never errors."""
    proto = study.get("protocolSection") or {}
    ident = proto.get("identificationModule") or {}
    status = proto.get("statusModule") or {}
    design = proto.get("designModule") or {}
    sponsor = _g(proto, "sponsorCollaboratorsModule", "leadSponsor", default={}) or {}
    branches = _g(study, "derivedSection", "conditionBrowseModule", "browseBranches", default=[]) or []
    outcomes_mod = proto.get("outcomesModule") or {}

    outcomes = []
    for kind, key in (("primary", "primaryOutcomes"), ("secondary", "secondaryOutcomes"), ("other", "otherOutcomes")):
        for o in outcomes_mod.get(key) or []:
            if o.get("measure"):
                outcomes.append({"kind": kind, "measure": o["measure"],
                                 "description": o.get("description"), "time_frame": o.get("timeFrame")})

    events = []   # only SERIOUS adverse events are kept (that is what the Side Effect Checker needs)
    for ev in _g(study, "resultsSection", "adverseEventsModule", "seriousEvents", default=[]) or []:
        if not ev.get("term"):
            continue
        stats = ev.get("stats") or []
        events.append({"term": ev["term"], "serious": True,
                       "affected": sum(s.get("numAffected") or 0 for s in stats),
                       "at_risk": sum(s.get("numAtRisk") or 0 for s in stats)})

    references = [{"pmid": str(r["pmid"]), "type": r.get("type"), "citation": r.get("citation")}
                  for r in _g(proto, "referencesModule", "references", default=[]) or [] if r.get("pmid")]

    return {
        "nct_id": ident.get("nctId"),
        "title": ident.get("briefTitle") or ident.get("officialTitle") or "(no title)",
        "sponsor": sponsor.get("name") or _g(ident, "organization", "fullName"),
        "sponsor_class": sponsor.get("class") or _g(ident, "organization", "class"),
        "phase": "/".join(design.get("phases") or []) or None,
        "status": status.get("overallStatus"),
        "research_area": (branches[0].get("name") if branches else None) or "Other",
        "conditions": _g(proto, "conditionsModule", "conditions", default=[]) or [],
        "start_date": norm_date(_g(status, "startDateStruct", "date")),
        "primary_completion": norm_date(_g(status, "primaryCompletionDateStruct", "date")),
        "completion_date": norm_date(_g(status, "completionDateStruct", "date")),
        "has_results": bool(study.get("hasResults")),
        "results_first_posted": norm_date(_g(status, "resultsFirstPostDateStruct", "date")),
        "enrollment": _g(design, "enrollmentInfo", "count"),
        "why_stopped": status.get("whyStopped"),
        "last_update_posted": norm_date(_g(status, "lastUpdatePostDateStruct", "date")),
        "outcomes": outcomes,
        "adverse_events": events,
        "references": references,
    }
