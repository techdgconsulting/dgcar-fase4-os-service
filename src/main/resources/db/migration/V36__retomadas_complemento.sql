ALTER TABLE os_complemento_pausas DROP CONSTRAINT os_complemento_pausas_estado_check;
ALTER TABLE os_complemento_pausas ALTER COLUMN estado TYPE VARCHAR(24);
ALTER TABLE os_complemento_pausas ADD CONSTRAINT os_complemento_pausas_estado_check
 CHECK (estado IN ('PENDENTE','PAUSADA','RECUSADA','RETOMADA_PENDENTE','RETOMADA','RETOMADA_RECUSADA'));
ALTER TABLE os_complemento_pausas ADD COLUMN retomada_comando_id UUID UNIQUE REFERENCES os_outbox(id);
ALTER TABLE os_complemento_pausas ADD COLUMN retomada_evento_id UUID UNIQUE;
