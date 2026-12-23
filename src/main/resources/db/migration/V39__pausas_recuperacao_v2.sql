CREATE TABLE os_preparacoes_recuperacao_v2 (
 operacao_id UUID PRIMARY KEY,
 saga_id UUID NOT NULL REFERENCES os_sagas(id),
 os_id UUID NOT NULL REFERENCES os_ordens(id),
 complemento_id UUID NOT NULL UNIQUE REFERENCES os_diagnosticos_complementares(operacao_id),
 conclusao_id UUID NOT NULL REFERENCES os_inbox_fechamento(mensagem_id),
 responsavel_id UUID NOT NULL,
 motivo VARCHAR(500) NOT NULL,
 estado VARCHAR(16) NOT NULL CHECK(estado IN ('PENDENTE','PRONTA','DIVERGENTE')),
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE os_preparacao_pausas_v2 (
 preparacao_id UUID NOT NULL REFERENCES os_preparacoes_recuperacao_v2(operacao_id),
 execucao_id UUID NOT NULL,
 comando_id UUID NOT NULL UNIQUE REFERENCES os_outbox(id),
 estado VARCHAR(16) NOT NULL CHECK(estado IN ('PENDENTE','PAUSADA','RECUSADA')),
 evento_id UUID UNIQUE REFERENCES os_inbox_pausas(mensagem_id),
 PRIMARY KEY(preparacao_id,execucao_id)
);
