CREATE TABLE os_controle_pagamento (
 saga_id UUID PRIMARY KEY REFERENCES os_sagas(id),
 os_id UUID NOT NULL REFERENCES os_ordens(id),
 cobranca_id UUID NOT NULL UNIQUE,
 evento_cobranca_id UUID NOT NULL UNIQUE REFERENCES os_inbox_resultado_cobranca(mensagem_id),
 correlation_id VARCHAR(128) NOT NULL,
 valor NUMERIC(18,2),
 operacao_ativa UUID,
 comando_ativo UUID REFERENCES os_outbox(id)
);
CREATE TABLE os_tentativas_pagamento (
 operacao_id UUID PRIMARY KEY,
 saga_id UUID NOT NULL REFERENCES os_controle_pagamento(saga_id),
 comando_id UUID NOT NULL UNIQUE REFERENCES os_outbox(id),
 resultado_simulado VARCHAR(8) NOT NULL CHECK(resultado_simulado IN ('approved','rejected')),
 status VARCHAR(12) NOT NULL CHECK(status IN ('PENDENTE','APROVADO','RECUSADO'))
);
CREATE TABLE os_inbox_resultado_pagamento (
 mensagem_id UUID PRIMARY KEY,
 conteudo JSONB NOT NULL,
 resultado VARCHAR(16) NOT NULL CHECK(resultado IN ('APLICADA','RECONCILIAR')),
 registrado_em TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);
