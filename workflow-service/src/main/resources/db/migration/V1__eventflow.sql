CREATE TABLE workflow_cases (
    case_id UUID PRIMARY KEY,
    state VARCHAR(16) NOT NULL CHECK (state IN ('SUBMITTED','PENDING_APPROVAL','APPROVED','REJECTED')),
    version INTEGER NOT NULL CHECK (version > 0),
    policy_version VARCHAR(32) NOT NULL,
    amount_minor BIGINT NOT NULL CHECK (amount_minor BETWEEN 1 AND 100000000),
    currency CHAR(3) NOT NULL CHECK (currency = 'INR'),
    employee_id VARCHAR(64) NOT NULL CHECK (employee_id ~ '^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$'),
    description VARCHAR(500) NOT NULL CHECK (length(description) > 0),
    created_at VARCHAR(40) NOT NULL,
    updated_at VARCHAR(40) NOT NULL
);

CREATE TABLE workflow_history (
    case_id UUID NOT NULL REFERENCES workflow_cases (case_id),
    version INTEGER NOT NULL CHECK (version > 0),
    event_id UUID NOT NULL,
    transition_type VARCHAR(16) NOT NULL CHECK (transition_type IN ('SUBMITTED','PENDING_APPROVAL','APPROVED','REJECTED')),
    state_after JSONB NOT NULL CHECK (jsonb_typeof(state_after) = 'object'),
    topic VARCHAR(64) NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id BETWEEN 0 AND 2),
    source_offset BIGINT NOT NULL CHECK (source_offset >= 0),
    occurred_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (case_id, version)
);

CREATE TABLE command_receipts (
    case_id UUID NOT NULL,
    event_id UUID NOT NULL,
    semantic_hash CHAR(64) NOT NULL CHECK (semantic_hash ~ '^[a-f0-9]{64}$'),
    outcome VARCHAR(8) NOT NULL CHECK (outcome IN ('APPLIED','REJECTED')),
    reason VARCHAR(32) CHECK (reason IN ('CASE_ALREADY_EXISTS','CASE_NOT_FOUND','STALE_VERSION','INVALID_TRANSITION','INVALID_BUSINESS_INPUT')),
    resulting_version INTEGER CHECK (resulting_version > 0),
    topic VARCHAR(64) NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id BETWEEN 0 AND 2),
    source_offset BIGINT NOT NULL CHECK (source_offset >= 0),
    occurred_at VARCHAR(40) NOT NULL,
    PRIMARY KEY (case_id, event_id),
    UNIQUE (topic, partition_id, source_offset),
    CHECK ((outcome = 'APPLIED' AND reason IS NULL AND resulting_version IS NOT NULL)
        OR (outcome = 'REJECTED' AND reason IS NOT NULL AND resulting_version IS NULL))
);

CREATE TABLE projection_checkpoints (
    topic VARCHAR(64) NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id BETWEEN 0 AND 2),
    next_offset BIGINT NOT NULL CHECK (next_offset >= 0),
    PRIMARY KEY (topic, partition_id)
);

CREATE TABLE command_conflicts (
    topic VARCHAR(64) NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id BETWEEN 0 AND 2),
    source_offset BIGINT NOT NULL CHECK (source_offset >= 0),
    case_id UUID NOT NULL,
    event_id UUID NOT NULL,
    incoming_hash CHAR(64) NOT NULL CHECK (incoming_hash ~ '^[a-f0-9]{64}$'),
    existing_hash CHAR(64) NOT NULL CHECK (existing_hash ~ '^[a-f0-9]{64}$'),
    reason VARCHAR(32) NOT NULL CHECK (reason = 'EVENT_ID_CONFLICT'),
    PRIMARY KEY (topic, partition_id, source_offset),
    FOREIGN KEY (case_id, event_id) REFERENCES command_receipts (case_id, event_id),
    CHECK (incoming_hash <> existing_hash)
);
