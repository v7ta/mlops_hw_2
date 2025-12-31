CREATE TABLE IF NOT EXISTS transactions_scores (
    id SERIAL PRIMARY KEY,
    transaction_id VARCHAR(255) NOT NULL,
    score FLOAT NOT NULL,
    fraud_flag INTEGER NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_fraud_flag ON transactions_scores(fraud_flag);
CREATE INDEX idx_created_at ON transactions_scores(created_at DESC);
