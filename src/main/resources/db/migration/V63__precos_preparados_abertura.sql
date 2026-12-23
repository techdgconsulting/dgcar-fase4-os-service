ALTER TABLE os_chaves_abertura_completa ADD COLUMN precos_preparados JSONB;
ALTER TABLE os_chaves_abertura_completa ADD CONSTRAINT os_chaves_precos_preparados_array CHECK (precos_preparados IS NULL OR jsonb_typeof(precos_preparados) = 'array');
