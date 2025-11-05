CREATE TABLE IF NOT EXISTS gas_prices (
    id SERIAL PRIMARY KEY,
    city VARCHAR(100),
    gasoline NUMERIC,
    midGrade NUMERIC,
    premium NUMERIC,
    diesel NUMERIC,
    state VARCHAR(2),
    collected_at TIMESTAMP DEFAULT NOW()
);
