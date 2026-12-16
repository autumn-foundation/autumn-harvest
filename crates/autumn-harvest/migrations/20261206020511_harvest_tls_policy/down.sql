-- Reverts 20261206020511_harvest_tls_policy.
SET LOCAL lock_timeout = '5s';

DROP TABLE IF EXISTS harvest_tls_policy;
