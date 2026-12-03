-- RegiTrace database schema (PostgreSQL)
-- Safe to run more than once: every statement uses IF NOT EXISTS.
-- Note: ClinicalTrials.gov sometimes gives dates as "2021-03" (month only).
-- The loader converts those to the first day of the month before saving.

-- ---------- people ----------
CREATE TABLE IF NOT EXISTS users (
    id            SERIAL PRIMARY KEY,
    username      TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role          TEXT NOT NULL CHECK (role IN ('user', 'reviewer', 'admin')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------- registry data (from ClinicalTrials.gov) ----------
CREATE TABLE IF NOT EXISTS trials (
    nct_id               TEXT PRIMARY KEY,
    title                TEXT NOT NULL,
    sponsor              TEXT,
    sponsor_class        TEXT,
    phase                TEXT,
    status               TEXT,
    research_area        TEXT,
    conditions           TEXT[] NOT NULL DEFAULT '{}',
    start_date           DATE,
    primary_completion   DATE,
    completion_date      DATE,
    has_results          BOOLEAN NOT NULL DEFAULT FALSE,
    results_first_posted DATE,
    enrollment           INTEGER,
    why_stopped          TEXT,
    last_update_posted   DATE,
    raw                  JSONB,
    fetched_at           TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS registered_outcomes (
    id          SERIAL PRIMARY KEY,
    nct_id      TEXT NOT NULL REFERENCES trials (nct_id) ON DELETE CASCADE,
    kind        TEXT NOT NULL CHECK (kind IN ('primary', 'secondary', 'other')),
    measure     TEXT NOT NULL,
    description TEXT,
    time_frame  TEXT
);

CREATE TABLE IF NOT EXISTS adverse_events (
    id       SERIAL PRIMARY KEY,
    nct_id   TEXT NOT NULL REFERENCES trials (nct_id) ON DELETE CASCADE,
    term     TEXT NOT NULL,
    serious  BOOLEAN NOT NULL DEFAULT FALSE,
    affected INTEGER,
    at_risk  INTEGER
);

-- ---------- publication data (from PubMed) ----------
CREATE TABLE IF NOT EXISTS publications (
    pmid       TEXT PRIMARY KEY,
    doi        TEXT,
    title      TEXT,
    journal    TEXT,
    pub_year   INTEGER,
    abstract   TEXT,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A trial can have several papers, and a paper can cover several trials.
-- link_source records HOW the link was found, because weak links lower confidence.
CREATE TABLE IF NOT EXISTS trial_publications (
    nct_id      TEXT NOT NULL REFERENCES trials (nct_id) ON DELETE CASCADE,
    pmid        TEXT NOT NULL REFERENCES publications (pmid) ON DELETE CASCADE,
    link_source TEXT NOT NULL CHECK (link_source IN ('registry_reference', 'pubmed_search')),
    PRIMARY KEY (nct_id, pmid)
);

CREATE TABLE IF NOT EXISTS published_outcomes (
    id     SERIAL PRIMARY KEY,
    pmid   TEXT NOT NULL REFERENCES publications (pmid) ON DELETE CASCADE,
    text   TEXT NOT NULL,
    method TEXT NOT NULL DEFAULT 'rule'
);

-- ---------- audit results ----------
CREATE TABLE IF NOT EXISTS audits (
    id             SERIAL PRIMARY KEY,
    nct_id         TEXT NOT NULL REFERENCES trials (nct_id) ON DELETE CASCADE,
    run_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    rules_version  TEXT NOT NULL DEFAULT '1',
    engine         TEXT,
    score          INTEGER,
    risk           TEXT CHECK (risk IN ('Low', 'Medium', 'High')),
    duration_ms    INTEGER,
    analysis       JSONB,
    trace          JSONB,
    comparison     JSONB,
    requested_by   INTEGER REFERENCES users (id) ON DELETE SET NULL
);

CREATE TABLE IF NOT EXISTS findings (
    id             SERIAL PRIMARY KEY,
    audit_id       INTEGER NOT NULL REFERENCES audits (id) ON DELETE CASCADE,
    nct_id         TEXT NOT NULL REFERENCES trials (nct_id) ON DELETE CASCADE,
    agent          TEXT NOT NULL,
    type           TEXT NOT NULL,
    severity       TEXT NOT NULL CHECK (severity IN ('high', 'medium', 'low')),
    title          TEXT NOT NULL,
    description    TEXT,
    raw_confidence REAL NOT NULL,
    confidence     REAL NOT NULL,
    needs_review   BOOLEAN NOT NULL DEFAULT FALSE,
    evidence       JSONB,
    status         TEXT NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending', 'valid', 'false_positive', 'inconclusive')),
    remembered     BOOLEAN NOT NULL DEFAULT FALSE,
    flagged        BOOLEAN NOT NULL DEFAULT FALSE,
    flag_reason    TEXT,
    flagged_by     INTEGER REFERENCES users (id) ON DELETE SET NULL,
    flagged_at     TIMESTAMPTZ
);

-- ---------- human review and memory ----------
-- agent and type are copied here so the memory survives when a trial is re-audited.
CREATE TABLE IF NOT EXISTS reviews (
    id          SERIAL PRIMARY KEY,
    finding_id  INTEGER REFERENCES findings (id) ON DELETE SET NULL,
    nct_id      TEXT NOT NULL REFERENCES trials (nct_id) ON DELETE CASCADE,
    agent       TEXT NOT NULL,
    type        TEXT NOT NULL,
    decision    TEXT NOT NULL CHECK (decision IN ('valid', 'false_positive', 'inconclusive')),
    note        TEXT,
    reviewer_id INTEGER REFERENCES users (id) ON DELETE SET NULL,
    reviewed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit_log (
    id         SERIAL PRIMARY KEY,
    user_id    INTEGER REFERENCES users (id) ON DELETE SET NULL,
    action     TEXT NOT NULL,
    detail     JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------- indexes for the searches the app will run ----------
CREATE INDEX IF NOT EXISTS idx_trials_sponsor  ON trials (sponsor);
CREATE INDEX IF NOT EXISTS idx_trials_area     ON trials (research_area);
CREATE INDEX IF NOT EXISTS idx_trials_status   ON trials (status);
CREATE INDEX IF NOT EXISTS idx_outcomes_trial  ON registered_outcomes (nct_id);
CREATE INDEX IF NOT EXISTS idx_audits_trial    ON audits (nct_id, run_at DESC);
CREATE INDEX IF NOT EXISTS idx_findings_audit  ON findings (audit_id);
CREATE INDEX IF NOT EXISTS idx_findings_status ON findings (status, flagged);
CREATE INDEX IF NOT EXISTS idx_reviews_memory  ON reviews (agent, type);

-- ---------- additions for the data import (safe to run again) ----------
ALTER TABLE trial_publications ADD COLUMN IF NOT EXISTS ref_type TEXT;            -- RESULT, DERIVED or BACKGROUND (from the registry)
ALTER TABLE trials             ADD COLUMN IF NOT EXISTS pubmed_checked_at TIMESTAMPTZ;  -- when PubMed was last searched for this trial
