-- Registros anteriores sem roteamento permanecem pendentes para reconciliação explícita.
ALTER TABLE os_outbox ADD COLUMN exchange VARCHAR(255);
ALTER TABLE os_outbox ADD COLUMN routing_key VARCHAR(255);
ALTER TABLE os_outbox ADD COLUMN correlation_id VARCHAR(255);
ALTER TABLE os_outbox ADD COLUMN causation_id UUID;
