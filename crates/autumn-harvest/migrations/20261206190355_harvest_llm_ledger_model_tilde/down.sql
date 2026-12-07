-- Restore the model check without `~`.
--
-- A row with `~` may exist by now. So the old check comes back `NOT VALID`.
-- It refuses each new row with `~`, and it keeps each stored row.
SET LOCAL lock_timeout = '5s';

ALTER TABLE harvest_llm_ledger
    DROP CONSTRAINT IF EXISTS harvest_llm_ledger_model_check;

ALTER TABLE harvest_llm_ledger
    ADD CONSTRAINT harvest_llm_ledger_model_check CHECK (
        octet_length(model) BETWEEN 1 AND 200
        AND model ~ '^[A-Za-z0-9._:/@+-]+$'
    ) NOT VALID;
