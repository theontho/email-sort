CREATE TABLE IF NOT EXISTS unsubscribe_requests (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    candidate_key TEXT NOT NULL,
    sender TEXT NOT NULL,
    sender_domain TEXT,
    status TEXT NOT NULL,
    method TEXT,
    url TEXT,
    error_message TEXT,
    logs TEXT,
    result_json TEXT,
    attempted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_unsubscribe_requests_candidate_key
ON unsubscribe_requests(candidate_key, updated_at);

CREATE INDEX IF NOT EXISTS idx_unsubscribe_requests_candidate_key_id
ON unsubscribe_requests(candidate_key, id);

CREATE INDEX IF NOT EXISTS idx_unsubscribe_requests_sender
ON unsubscribe_requests(sender, updated_at);
