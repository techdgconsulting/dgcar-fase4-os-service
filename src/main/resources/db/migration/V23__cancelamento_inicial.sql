CREATE TABLE os_cancelamentos (
    operacao_id UUID PRIMARY KEY,
    os_id UUID NOT NULL UNIQUE REFERENCES os_ordens(id),
    saga_id UUID NOT NULL UNIQUE REFERENCES os_sagas(id),
    responsavel_id UUID NOT NULL,
    motivo VARCHAR(500) NOT NULL,
    cancelado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
