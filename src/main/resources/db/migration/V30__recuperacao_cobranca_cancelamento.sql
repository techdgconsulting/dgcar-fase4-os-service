CREATE TABLE os_recuperacoes_cobranca_cancelamento (
 operacao_id UUID PRIMARY KEY,
 cancelamento_id UUID NOT NULL REFERENCES os_cancelamentos(operacao_id),
 responsavel_id UUID NOT NULL,
 motivo VARCHAR(500) NOT NULL,
 evento_id UUID NOT NULL REFERENCES os_inbox_resultado_cobranca(mensagem_id),
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
