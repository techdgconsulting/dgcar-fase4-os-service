CREATE TABLE os_revisao_conciliacoes (
    operacao_id UUID PRIMARY KEY,
    cancelamento_id UUID NOT NULL UNIQUE REFERENCES os_cancelamentos(operacao_id),
    responsavel_id UUID NOT NULL,
    motivo VARCHAR(500) NOT NULL,
    registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE os_revisao_reservas (
    cancelamento_id UUID NOT NULL REFERENCES os_revisao_conciliacoes(cancelamento_id),
    reserva_id UUID NOT NULL,
    itens JSONB NOT NULL CHECK (jsonb_typeof(itens)='array'),
    estado VARCHAR(20) NOT NULL CHECK (estado IN ('PENDENTE','BAIXANDO','LIBERANDO','LIBERADA')),
    comando_ativo UUID REFERENCES os_outbox(id),
    PRIMARY KEY(cancelamento_id,reserva_id)
);
CREATE TABLE os_revisao_comandos (
    comando_id UUID PRIMARY KEY REFERENCES os_outbox(id),
    cancelamento_id UUID NOT NULL REFERENCES os_revisao_conciliacoes(cancelamento_id)
);
CREATE TABLE os_inbox_revisao_cancelamento (
    mensagem_id UUID PRIMARY KEY,
    conteudo JSONB NOT NULL,
    resultado VARCHAR(20) NOT NULL
);
