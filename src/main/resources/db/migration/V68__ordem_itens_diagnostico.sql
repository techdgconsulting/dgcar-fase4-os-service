ALTER TABLE os_itens_antes_diagnostico ADD COLUMN ordem_registro BIGINT GENERATED ALWAYS AS IDENTITY;
CREATE UNIQUE INDEX os_itens_antes_diagnostico_ordem_registro ON os_itens_antes_diagnostico (ordem_registro);
