ALTER TABLE os_ordens ADD COLUMN cliente_id BIGINT CHECK (cliente_id > 0);
ALTER TABLE os_ordens ADD COLUMN veiculo_id BIGINT CHECK (veiculo_id > 0);
CREATE TABLE os_aberturas (
    requisicao_id UUID PRIMARY KEY,
    cliente_id BIGINT NOT NULL CHECK (cliente_id > 0),
    veiculo_id BIGINT NOT NULL CHECK (veiculo_id > 0),
    ordem_id UUID NOT NULL UNIQUE REFERENCES os_ordens(id) DEFERRABLE INITIALLY DEFERRED,
    saga_id UUID NOT NULL UNIQUE REFERENCES os_sagas(id) DEFERRABLE INITIALLY DEFERRED,
    criado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
