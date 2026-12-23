CREATE TABLE os_revisoes_rejeicao_estoque (
 sequencia BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
 operacao_id UUID PRIMARY KEY,
 cancelamento_id UUID NOT NULL REFERENCES os_cancelamentos(operacao_id),
 reserva_id UUID NOT NULL,
 comando_id UUID NOT NULL REFERENCES os_outbox(id),
 responsavel_id UUID NOT NULL,
 decisao VARCHAR(30) NOT NULL CHECK (decisao IN ('MANTER_BLOQUEADA', 'AUTORIZAR_RETENTATIVA')),
 motivo VARCHAR(500) NOT NULL,
 evidencias JSONB NOT NULL,
 fotografia_catalog JSONB NOT NULL,
 comando JSONB NOT NULL,
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX os_revisoes_rejeicao_comando_idx ON os_revisoes_rejeicao_estoque (comando_id, sequencia DESC);
ALTER TABLE os_retentativas_revisao_estoque ADD COLUMN revisao_id UUID UNIQUE REFERENCES os_revisoes_rejeicao_estoque(operacao_id);
