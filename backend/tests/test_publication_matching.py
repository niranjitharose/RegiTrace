"""Offline unit tests for RegiTrace publication matching.   Run: python -m tests.test_publication_matching"""
from __future__ import annotations

import xml.etree.ElementTree as ET
from services import publication_matcher as pm


SAMPLE_XML = b"""<PubmedArticleSet>
  <PubmedArticle>
    <MedlineCitation>
      <PMID Version="1">15968009</PMID>
      <Article>
        <Journal>
          <JournalIssue><PubDate><Year>2005</Year></PubDate></JournalIssue>
          <Title>Annals of internal medicine</Title>
        </Journal>
        <ArticleTitle>The effect of combined estrogen and progesterone hormone replacement therapy on disease activity in systemic lupus erythematosus: a randomized trial.</ArticleTitle>
        <Abstract>
          <AbstractText Label="METHODS">Randomized double-blind trial in women with systemic lupus erythematosus receiving Premarin and Provera.</AbstractText>
        </Abstract>
        <AuthorList>
          <Author><LastName>Buyon</LastName><ForeName>Jill P</ForeName></Author>
          <Author><LastName>Petri</LastName><ForeName>Michelle A</ForeName></Author>
        </AuthorList>
        <PublicationTypeList>
          <PublicationType>Randomized Controlled Trial</PublicationType>
        </PublicationTypeList>
        <DataBankList>
          <DataBank>
            <DataBankName>ClinicalTrials.gov</DataBankName>
            <AccessionNumberList>
              <AccessionNumber>NCT00000419</AccessionNumber>
              <AccessionNumber>NOT_AN_NCT</AccessionNumber>
            </AccessionNumberList>
          </DataBank>
          <DataBank>
            <DataBankName>ISRCTN</DataBankName>
            <AccessionNumberList>
              <AccessionNumber>NCT99999999</AccessionNumber>
            </AccessionNumberList>
          </DataBank>
        </DataBankList>
      </Article>
      <MeshHeadingList>
        <MeshHeading><DescriptorName>Lupus Erythematosus, Systemic</DescriptorName></MeshHeading>
      </MeshHeadingList>
    </MedlineCitation>
    <PubmedData>
      <ArticleIdList>
        <ArticleId IdType="doi">10.7326/0003-4819-142-12_part_1-200506210-00004</ArticleId>
      </ArticleIdList>
    </PubmedData>
  </PubmedArticle>
</PubmedArticleSet>"""


SAMPLE_TRIAL_RAW = {
    "protocolSection": {
        "identificationModule": {
            "nctId": "NCT00000419",
            "briefTitle": "Safety of Estrogens in Lupus: Hormone Replacement Therapy",
            "officialTitle": "Safety of Estrogens in Lupus Erythematosus - National Assessment (SELENA): Hormone Replacement Therapy",
        },
        "conditionsModule": {"conditions": ["Systemic Lupus Erythematosus"]},
        "armsInterventionsModule": {"interventions": [{"name": "Premarin and Provera"}]},
        "contactsLocationsModule": {
            "overallOfficials": [
                {"name": "Jill Buyon, M.D.", "role": "PRINCIPAL_INVESTIGATOR"},
                {"name": "Michelle Petri, M.D.", "role": "STUDY_DIRECTOR"},
            ]
        },
        "statusModule": {
            "startDateStruct": {"date": "1996-04"},
            "completionDateStruct": {"date": "2002-08"},
            "studyFirstPostDateStruct": {"date": "1999-11-04"},
        },
        "designModule": {
            "studyType": "INTERVENTIONAL",
            "phases": ["PHASE3"],
            "designInfo": {"allocation": "RANDOMIZED", "maskingInfo": {"masking": "DOUBLE"}},
        },
        "eligibilityModule": {"sex": "FEMALE"},
    }
}


def test_databank_extraction_strict():
    parsed = pm.parse_pubmed_xml_set(SAMPLE_XML)
    assert len(parsed) == 1
    art = parsed[0]
    assert art["pmid"] == "15968009"
    # Must include NCT00000419 from ClinicalTrials.gov, ignore NOT_AN_NCT, and ignore ISRCTN's NCT99999999
    assert art["databank_ncts"] == ["NCT00000419"]
    assert art["pub_year"] == 2005
    assert art["author_last_names"] == ["buyon", "petri"]
    print("ok  databank_extraction_strict")


def test_evidence_scoring_and_status_safety():
    profile = pm.extract_trial_profile(
        "NCT00000419",
        "Safety of Estrogens in Lupus: Hormone Replacement Therapy",
        SAMPLE_TRIAL_RAW,
    )
    art = pm.parse_pubmed_xml_set(SAMPLE_XML)[0]
    scored = pm.score_candidate_evidence(profile, art, registry_ref_type="RESULT", discovery_query="test")
    assert scored["similarity_score"] >= 0.9
    assert scored["candidate_status"] == "Pending Review"  # NEVER auto-Verified!
    bd = scored["evidence_details"]["score_breakdown"]
    assert "structured_si_nct" in bd
    assert "registry_reference" in bd
    assert "author_investigator_match" in bd
    assert "condition_match" in bd
    assert "intervention_match" in bd

    # Unrelated paper with conflicting NCT in abstract and wrong year
    bad_art = {
        "pmid": "99999999",
        "title": "Estrogens in unrelated disease",
        "abstract": "Registered as NCT12345678 in men.",
        "author_last_names": ["smith"],
        "pub_year": 1990,
        "publication_types": [],
        "mesh_terms": [],
        "databank_ncts": [],
    }
    bad_scored = pm.score_candidate_evidence(profile, bad_art)
    assert bad_scored["similarity_score"] < 0.15
    assert bad_scored["candidate_status"] == "Inconclusive"
    assert bad_scored["evidence_details"]["nct_evidence"]["other_ncts_found"] == ["NCT12345678"]
    print("ok  evidence_scoring_and_status_safety")


def test_uid_slice_partitioning():
    client = pm.NcbiClient(email="test@example.com")
    fake_pmids = [10, 20, 30, 40, 50]

    def fake_esearch(term, retmax=20, retstart=0, sort=None, nct_id=None):
        lo_hi = term.split("AND ")[1].replace("[uid]", "").split(":")
        lo, hi = int(lo_hi[0]), int(lo_hi[1])
        hits = [str(p) for p in fake_pmids if lo <= p <= hi]
        return {"count": len(hits), "idlist": hits[:retmax], "querytranslation": term}

    client.esearch = fake_esearch  # type: ignore[method-assign]
    slices = list(client.iter_clinicaltrials_si_uid_slices(uid_lo=1, uid_hi=60, max_per_slice=2))
    collected = [p for _, _, _, _, ids in slices for p in ids]
    assert collected == ["10", "20", "30", "40", "50"]
    assert len(slices) >= 3
    print("ok  uid_slice_partitioning")


def test_query_builder():
    profile = pm.extract_trial_profile(
        "NCT00000419",
        "Safety of Estrogens in Lupus: Hormone Replacement Therapy",
        SAMPLE_TRIAL_RAW,
    )
    queries = pm.build_title_search_queries(profile)
    names = [name for name, _ in queries]
    assert "pi_title" in names
    assert "title_core_5" in names
    assert "condition_intervention" in names
    print("ok  query_builder")


if __name__ == "__main__":
    test_databank_extraction_strict()
    test_evidence_scoring_and_status_safety()
    test_uid_slice_partitioning()
    test_query_builder()
    print("\nALL PUBLICATION MATCHING OFFLINE TESTS PASSED")
