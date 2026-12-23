CREATE TABLE os_recuperacoes_conclusao_pausa (
 operacao_id UUID PRIMARY KEY,
 saga_id UUID NOT NULL REFERENCES os_sagas(id),
 os_id UUID NOT NULL REFERENCES os_ordens(id),
 complemento_id UUID NOT NULL REFERENCES os_diagnosticos_complementares(operacao_id),
 conclusao_id UUID NOT NULL UNIQUE REFERENCES os_inbox_fechamento(mensagem_id),
 responsavel_id UUID NOT NULL,
 motivo VARCHAR(500) NOT NULL,
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
