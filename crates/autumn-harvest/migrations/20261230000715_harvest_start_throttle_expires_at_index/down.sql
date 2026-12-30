-- Reverse of the expiry index for the start-throttle scanner.
SET LOCAL lock_timeout = '5s';

DROP INDEX IF EXISTS idx_harvest_start_throttle_expires_at;
