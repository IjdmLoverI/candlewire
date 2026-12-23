-- The program writes only these values; the database now refuses anything else.
ALTER TABLE candles ADD CONSTRAINT candles_interval CHECK (interval IN ('1s', '1m'));
ALTER TABLE alerts ADD CONSTRAINT alerts_direction CHECK (direction IN ('above', 'below'));
