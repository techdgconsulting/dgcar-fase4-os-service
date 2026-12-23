ALTER TABLE os_preparacoes_recuperacao_v2 DROP CONSTRAINT os_preparacoes_recuperacao_v2_estado_check;
ALTER TABLE os_preparacoes_recuperacao_v2 ALTER COLUMN estado TYPE VARCHAR(24);
ALTER TABLE os_preparacoes_recuperacao_v2 ADD CONSTRAINT os_preparacoes_recuperacao_v2_estado_check
 CHECK (estado IN ('PENDENTE','PRONTA','DIVERGENTE','INTERROMPENDO','INTERROMPIDA'));
ALTER TABLE os_preparacao_pausas_v2 DROP CONSTRAINT os_preparacao_pausas_v2_estado_check;
ALTER TABLE os_preparacao_pausas_v2 ADD CONSTRAINT os_preparacao_pausas_v2_estado_check
 CHECK (estado IN ('PENDENTE','PAUSADA','RECUSADA','RETOMADA_PENDENTE','RETOMADA','RETOMADA_RECUSADA','INTERRUPCAO_PENDENTE','INTERROMPIDA','INTERRUPCAO_RECUSADA'));
ALTER TABLE os_preparacao_pausas_v2
 ADD COLUMN interrupcao_comando_id UUID UNIQUE REFERENCES os_outbox(id),
 ADD COLUMN interrupcao_evento_id UUID UNIQUE REFERENCES os_inbox_interrupcao_cancelamento(mensagem_id);
