ALTER TABLE os_aberturas ADD COLUMN precos_iniciais JSONB NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE os_aberturas ADD CONSTRAINT os_aberturas_precos_iniciais_array CHECK (jsonb_typeof(precos_iniciais) = 'array');
