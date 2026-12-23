ALTER TABLE os_confirmacoes_abertura_customer
    ADD COLUMN tentativas INTEGER NOT NULL DEFAULT 0 CHECK (tentativas >= 0),
    ADD COLUMN proxima_tentativa_em TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    ADD COLUMN divergente_em TIMESTAMPTZ;

CREATE INDEX os_confirmacoes_customer_agendadas_idx
    ON os_confirmacoes_abertura_customer (proxima_tentativa_em, requisicao_id)
    WHERE confirmada_em IS NULL AND divergente_em IS NULL;
