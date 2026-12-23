ALTER TABLE os_sagas ADD COLUMN diagnostico_orcamento_versao INTEGER NOT NULL DEFAULT 1 CHECK (diagnostico_orcamento_versao > 0);
CREATE TABLE os_diagnosticos_complementares (
 operacao_id UUID PRIMARY KEY,
 os_id UUID NOT NULL REFERENCES os_ordens(id),
 saga_id UUID NOT NULL REFERENCES os_sagas(id),
 responsavel_id UUID NOT NULL,
 motivo VARCHAR(500) NOT NULL,
 versao_orcamento INTEGER NOT NULL CHECK (versao_orcamento > 1),
 comando_id UUID NOT NULL UNIQUE REFERENCES os_outbox(id),
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
 UNIQUE (saga_id, versao_orcamento)
);
