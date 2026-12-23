ALTER TABLE os_aberturas ADD COLUMN itens_iniciais JSONB NOT NULL DEFAULT '[]'::jsonb;
ALTER TABLE os_aberturas ADD CONSTRAINT os_aberturas_itens_iniciais_array CHECK (jsonb_typeof(itens_iniciais) = 'array');
