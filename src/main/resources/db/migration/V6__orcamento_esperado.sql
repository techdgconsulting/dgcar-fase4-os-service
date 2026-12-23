ALTER TABLE os_sagas ADD COLUMN orcamento_esperado_id BIGINT;
ALTER TABLE os_sagas ADD COLUMN orcamento_esperado_versao INTEGER;
ALTER TABLE os_sagas ADD CONSTRAINT os_saga_orcamento_esperado_check CHECK (
    (orcamento_esperado_id IS NULL AND orcamento_esperado_versao IS NULL) OR
    (orcamento_esperado_id IS NOT NULL AND orcamento_esperado_versao IS NOT NULL AND orcamento_esperado_id > 0 AND orcamento_esperado_versao > 0)
);
