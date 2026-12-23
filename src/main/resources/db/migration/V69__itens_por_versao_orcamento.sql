ALTER TABLE os_itens_antes_diagnostico ADD COLUMN orcamento_versao INTEGER NOT NULL DEFAULT 1 CHECK (orcamento_versao > 0);
CREATE INDEX os_itens_antes_diagnostico_versao ON os_itens_antes_diagnostico (saga_id,orcamento_versao,ordem_registro);
