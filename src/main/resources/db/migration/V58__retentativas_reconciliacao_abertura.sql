ALTER TABLE os_reconciliacoes_abertura
    ADD COLUMN tentativas INTEGER NOT NULL DEFAULT 0 CHECK (tentativas >= 0),
    ADD COLUMN proxima_tentativa_em TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    ADD COLUMN divergente_em TIMESTAMPTZ;

CREATE INDEX os_reconciliacoes_abertura_agendadas_idx
    ON os_reconciliacoes_abertura(proxima_tentativa_em,requisicao_id)
    WHERE concluida_em IS NULL AND divergente_em IS NULL;
