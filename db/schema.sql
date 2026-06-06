CREATE TABLE rules (
  id SERIAL PRIMARY KEY,
  symbol TEXT NOT NULL,
  condition TEXT NOT NULL CHECK (condition IN ('price_above','price_below','volume_spike')),
  threshold FLOAT NOT NULL,
  active BOOLEAN DEFAULT true,
  created_at TIMESTAMPTZ DEFAULT now()
);

CREATE TABLE alerts (
  id SERIAL PRIMARY KEY,
  rule_id INT REFERENCES rules(id) ON DELETE SET NULL,
  symbol TEXT NOT NULL,
  condition TEXT NOT NULL,
  threshold FLOAT NOT NULL,
  triggered_price FLOAT NOT NULL,
  triggered_at TIMESTAMPTZ DEFAULT now()
);

CREATE INDEX idx_rules_symbol ON rules(symbol) WHERE active = true;
CREATE INDEX idx_alerts_triggered_at ON alerts(triggered_at DESC);
