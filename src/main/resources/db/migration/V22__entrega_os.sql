CREATE TABLE os_entregas (
    operacao_id UUID PRIMARY KEY,
    os_id UUID NOT NULL UNIQUE REFERENCES os_ordens(id),
    saga_id UUID NOT NULL UNIQUE REFERENCES os_sagas(id),
    responsavel_id UUID NOT NULL,
    entregue_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
