-- Allow `~` in a model id of the cost ledger.
--
-- OpenRouter names a moving alias with a leading `~`, such as
-- `~google/gemini-neon-latest`. The old check refused it. So an agent that
-- used an alias recorded each turn under the model `unknown`.
--
-- The new set holds every id that the old set held. So each existing row
-- already meets the new check, and the migration does not scan the table.
-- `NOT VALID` keeps the swap of the check to a short lock. It still checks
-- every new row. The migration runs in one transaction. So a `VALIDATE
-- CONSTRAINT` here would scan the table under the `ACCESS EXCLUSIVE` lock of
-- the drop, and ledger writes would wait for the scan.
SET LOCAL lock_timeout = '5s';

ALTER TABLE harvest_llm_ledger
    DROP CONSTRAINT IF EXISTS harvest_llm_ledger_model_check;

-- A model id is a token: no space, no control character, no NUL.
ALTER TABLE harvest_llm_ledger
    ADD CONSTRAINT harvest_llm_ledger_model_check CHECK (
        octet_length(model) BETWEEN 1 AND 200
        AND model ~ '^[A-Za-z0-9._:/@+~-]+$'
    ) NOT VALID;
