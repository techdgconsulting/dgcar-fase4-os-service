ALTER TABLE os_cancelamento_interrupcoes DROP CONSTRAINT os_cancelamento_interrupcoes_estado_check;
ALTER TABLE os_cancelamento_interrupcoes ADD CONSTRAINT os_cancelamento_interrupcoes_estado_check CHECK (estado IN ('PENDENTE','CONFIRMADA','RECUSADA'));
