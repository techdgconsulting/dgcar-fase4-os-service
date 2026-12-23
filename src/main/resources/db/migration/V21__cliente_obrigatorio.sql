-- Ordens anteriores sem cliente devem ser corrigidas antes desta migração.
ALTER TABLE os_ordens ALTER COLUMN cliente_id SET NOT NULL;
