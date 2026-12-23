ALTER TABLE os_entregas ADD COLUMN encerrado_em TIMESTAMPTZ;
ALTER TABLE os_entregas ADD CONSTRAINT os_encerramento_apos_entrega
    CHECK (encerrado_em IS NULL OR encerrado_em >= entregue_em);
