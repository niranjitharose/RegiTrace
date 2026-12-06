-- Additive, non-destructive PostgreSQL schema for RegiTrace publication matching.
-- Safe to run multiple times; never drops, deletes, or overwrites existing records.

CREATE TABLE IF NOT EXISTS pubmed_title_match_candidates (
    id               BIGSERIAL PRIMARY KEY,
    nct_id           TEXT NOT NULL REFERENCES clinical_trials (nct_id) ON DELETE CASCADE,
    pmid             TEXT NOT NULL REFERENCES pubmed_articles (pmid) ON DELETE CASCADE,
    trial_title      TEXT,
    article_title    TEXT,
    match_method     TEXT NOT NULL,
    similarity_score REAL NOT NULL DEFAULT 0.0,
    evidence_details JSONB NOT NULL DEFAULT '{}'::jsonb,
    candidate_status TEXT NOT NULL DEFAULT 'Pending Review'
                     CHECK (candidate_status IN ('Pending Review', 'Verified', 'Rejected', 'Inconclusive')),
    review_status    TEXT NOT NULL DEFAULT 'Unreviewed'
                     CHECK (review_status IN ('Unreviewed', 'Pending Review', 'Verified', 'Rejected', 'Inconclusive')),
    reviewer_notes   TEXT,
    reviewed_by      TEXT,
    reviewed_at      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (nct_id, pmid)
);

CREATE TABLE IF NOT EXISTS trial_publication_evidence (
    id               BIGSERIAL PRIMARY KEY,
    nct_id           TEXT NOT NULL REFERENCES clinical_trials (nct_id) ON DELETE CASCADE,
    pmid             TEXT NOT NULL REFERENCES pubmed_articles (pmid) ON DELETE CASCADE,
    match_method     TEXT NOT NULL,
    evidence_source  TEXT NOT NULL,
    confidence       REAL NOT NULL,
    evidence_details JSONB NOT NULL DEFAULT '{}'::jsonb,
    discovered_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (nct_id, pmid, match_method)
);

CREATE TABLE IF NOT EXISTS pubmed_si_sync_state (
    slice_key       TEXT PRIMARY KEY,
    uid_lo          BIGINT NOT NULL,
    uid_hi          BIGINT NOT NULL,
    pubmed_count    INTEGER NOT NULL DEFAULT 0,
    processed_count INTEGER NOT NULL DEFAULT 0,
    links_added     INTEGER NOT NULL DEFAULT 0,
    status          TEXT NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING', 'IN_PROGRESS', 'COMPLETED', 'FAILED')),
    last_error      TEXT,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pubmed_title_discovery_progress (
    nct_id           TEXT PRIMARY KEY REFERENCES clinical_trials (nct_id) ON DELETE CASCADE,
    status           TEXT NOT NULL DEFAULT 'PENDING'
                     CHECK (status IN ('PENDING', 'COMPLETED', 'FAILED')),
    candidates_found INTEGER NOT NULL DEFAULT 0,
    query_used       TEXT,
    last_error       TEXT,
    searched_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pubmed_api_failures (
    id            BIGSERIAL PRIMARY KEY,
    run_id        BIGINT,
    endpoint      TEXT NOT NULL,
    nct_id        TEXT,
    query_or_ids  TEXT,
    status_code   INTEGER,
    error_message TEXT NOT NULL,
    attempts      INTEGER NOT NULL DEFAULT 1,
    resolved      BOOLEAN NOT NULL DEFAULT FALSE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS pubmed_matching_runs (
    id          BIGSERIAL PRIMARY KEY,
    run_mode    TEXT NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ,
    status      TEXT NOT NULL DEFAULT 'RUNNING',
    stats       JSONB NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_candidates_status
    ON pubmed_title_match_candidates (candidate_status);
CREATE INDEX IF NOT EXISTS idx_candidates_nct
    ON pubmed_title_match_candidates (nct_id);
CREATE INDEX IF NOT EXISTS idx_candidates_score
    ON pubmed_title_match_candidates (similarity_score DESC);
CREATE INDEX IF NOT EXISTS idx_evidence_nct_pmid
    ON trial_publication_evidence (nct_id, pmid);
CREATE INDEX IF NOT EXISTS idx_trial_pubs_method
    ON trial_publications (match_method);
CREATE INDEX IF NOT EXISTS idx_trial_pub_refs_pmid
    ON trial_publication_references (pmid);
CREATE INDEX IF NOT EXISTS idx_api_failures_created
    ON pubmed_api_failures (created_at DESC);
