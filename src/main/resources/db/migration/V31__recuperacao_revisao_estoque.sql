CREATE TABLE os_recuperacoes_revisao_estoque (
 operacao_id UUID PRIMARY KEY,
 cancelamento_id UUID NOT NULL REFERENCES os_cancelamentos(operacao_id),
 reserva_id UUID NOT NULL,
 responsavel_id UUID NOT NULL,
 motivo VARCHAR(500) NOT NULL,
 evento_id UUID NOT NULL REFERENCES os_inbox_revisao_cancelamento(mensagem_id),
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
