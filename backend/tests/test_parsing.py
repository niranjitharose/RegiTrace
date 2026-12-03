"""Offline tests: no internet or database needed.   Run:  python -m tests.test_parsing"""
import json
import tempfile
from pathlib import Path

import import_data
from services import clinical_trials as ct
from services import pubmed

STUDY = {
    "protocolSection": {
        "identificationModule": {"nctId": "NCT01234567", "briefTitle": "A test trial",
                                 "organization": {"fullName": "Org X", "class": "OTHER"}},
        "statusModule": {"overallStatus": "COMPLETED", "whyStopped": None,
                         "startDateStruct": {"date": "2019-03"}, "primaryCompletionDateStruct": {"date": "2021-06-15"},
                         "completionDateStruct": {"date": "2021-09"}, "lastUpdatePostDateStruct": {"date": "2022-01-05"}},
        "sponsorCollaboratorsModule": {"leadSponsor": {"name": "Acme Pharma", "class": "INDUSTRY"}},
        "conditionsModule": {"conditions": ["Breast Cancer"]},
        "designModule": {"phases": ["PHASE2", "PHASE3"], "enrollmentInfo": {"count": 120}},
        "outcomesModule": {
            "primaryOutcomes": [{"measure": "Overall survival", "timeFrame": "24 months"}],
            "secondaryOutcomes": [{"measure": "Progression-free survival", "description": "d", "timeFrame": "12 months"}]},
        "referencesModule": {"references": [{"pmid": "111", "type": "RESULT", "citation": "c"}, {"citation": "no pmid"}]},
    },
    "derivedSection": {"conditionBrowseModule": {"browseBranches": [{"abbrev": "BC04", "name": "Neoplasms"}]}},
    "resultsSection": {"adverseEventsModule": {"seriousEvents": [
        {"term": "Pneumonia", "stats": [{"numAffected": 3, "numAtRisk": 60}, {"numAffected": 1, "numAtRisk": 60}]}]}},
    "hasResults": True,
}

PUBMED_XML = """<PubmedArticleSet><PubmedArticle><MedlineCitation><PMID Version="1">111</PMID><Article>
<Journal><JournalIssue><PubDate><Year>2021</Year></PubDate></JournalIssue><Title>Journal of Tests</Title></Journal>
<ArticleTitle>A <i>test</i> title.</ArticleTitle><Abstract><AbstractText Label="BACKGROUND">Background text.</AbstractText>
<AbstractText Label="RESULTS">Result text.</AbstractText></Abstract><DataBankList><DataBank><DataBankName>ClinicalTrials.gov</DataBankName>
<AccessionNumberList><AccessionNumber>NCT01234567</AccessionNumber></AccessionNumberList></DataBank></DataBankList></Article></MedlineCitation>
<PubmedData><ArticleIdList><ArticleId IdType="pubmed">111</ArticleId><ArticleId IdType="doi">10.1/abc</ArticleId></ArticleIdList></PubmedData>
</PubmedArticle></PubmedArticleSet>"""


def test_parse_study():
    t = ct.parse_study(STUDY)
    assert t["nct_id"] == "NCT01234567" and t["title"] == "A test trial"
    assert t["sponsor"] == "Acme Pharma" and t["phase"] == "PHASE2/PHASE3"
    assert t["research_area"] == "Neoplasms" and t["conditions"] == ["Breast Cancer"]
    assert t["start_date"] == "2019-03-01" and t["completion_date"] == "2021-09-01"
    assert t["has_results"] is True and t["enrollment"] == 120
    assert [o["kind"] for o in t["outcomes"]] == ["primary", "secondary"]
    assert t["adverse_events"] == [{"term": "Pneumonia", "serious": True, "affected": 4, "at_risk": 120}]
    assert t["references"] == [{"pmid": "111", "type": "RESULT", "citation": "c"}]
    empty = ct.parse_study({})  # a record with almost nothing must not crash
    assert empty["nct_id"] is None and empty["outcomes"] == [] and empty["research_area"] == "Other"
    print("ok  parse_study")


def test_dates():
    assert ct.norm_date("2021-03") == "2021-03-01" and ct.norm_date("2021") == "2021-01-01"
    assert ct.norm_date("2021-02-30") is None and ct.norm_date(None) is None
    print("ok  norm_date")


def test_pagination():
    pages = {None: {"studies": [{"n": 1}, {"n": 2}], "nextPageToken": "A"},
             "A": {"studies": [{"n": 3}, {"n": 4}], "nextPageToken": "B"},
             "B": {"studies": [{"n": 5}]}}
    calls = []

    def fake_get(url, params=None, retries=5):
        calls.append(dict(params))
        return pages[params.get("pageToken")]
    real, ct._get = ct._get, fake_get
    try:
        assert [s["n"] for s in ct.iter_studies()] == [1, 2, 3, 4, 5]          # follows every token
        assert [s["n"] for s in ct.iter_studies(max_records=3)] == [1, 2, 3]   # stops at the limit
    finally:
        ct._get = real
    assert calls[0]["pageSize"] == 1000
    print("ok  pagination")


def test_pubmed_xml():
    a = pubmed.parse_articles_xml(PUBMED_XML)[0]
    assert a["pmid"] == "111" and a["title"] == "A test title." and a["pub_year"] == 2021
    assert a["abstract"] == "BACKGROUND: Background text.\nRESULTS: Result text."
    assert a["doi"] == "10.1/abc" and a["nct_ids"] == ["NCT01234567"] and a["journal"] == "Journal of Tests"
    real_search, real_fetch = pubmed.esearch, pubmed.fetch_articles
    pubmed.esearch = lambda term, retmax=100: ["111"]
    pubmed.fetch_articles = lambda pmids, batch_size=200: pubmed.parse_articles_xml(PUBMED_XML)
    try:
        found = pubmed.find_articles_for_trials(["NCT01234567", "NCT09999999"])
    finally:
        pubmed.esearch, pubmed.fetch_articles = real_search, real_fetch
    assert list(found) == ["NCT01234567"]   # the paper is matched to the right trial only
    print("ok  pubmed parsing and trial matching")


def test_jsonl_writer():
    with tempfile.TemporaryDirectory() as d:
        import_data.DATA = Path(d)
        w = import_data.JsonlWriter("Breast Cancer")
        w.save_page([ct.parse_study(STUDY)])
        w.close()
        line = json.loads((Path(d) / "trials_breast_cancer.jsonl").read_text().splitlines()[0])
        assert line["nct_id"] == "NCT01234567"
    print("ok  jsonl writer")


if __name__ == "__main__":
    test_parse_study(); test_dates(); test_pagination(); test_pubmed_xml(); test_jsonl_writer()
    print("\nALL OFFLINE TESTS PASSED")
