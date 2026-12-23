CREATE TABLE os_cancelamento_reservas (
    cancelamento_id UUID NOT NULL REFERENCES os_cancelamentos(operacao_id),
    reserva_id UUID NOT NULL,
    estado VARCHAR(20) NOT NULL CHECK (estado IN ('PENDENTE','LIBERANDO','LIBERADA')),
    comando_id UUID UNIQUE REFERENCES os_outbox(id),
    evento_id UUID UNIQUE,
    PRIMARY KEY(cancelamento_id,reserva_id)
);
CREATE TABLE os_inbox_liberacao_cancelamento (
    mensagem_id UUID PRIMARY KEY,
    conteudo JSONB NOT NULL,
    resultado VARCHAR(20) NOT NULL
);
