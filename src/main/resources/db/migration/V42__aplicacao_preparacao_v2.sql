ALTER TABLE os_preparacoes_recuperacao_v2 DROP CONSTRAINT os_preparacoes_recuperacao_v2_estado_check;
ALTER TABLE os_preparacoes_recuperacao_v2 ADD CONSTRAINT os_preparacoes_recuperacao_v2_estado_check
 CHECK (estado IN ('PENDENTE','PRONTA','DIVERGENTE','INTERROMPENDO','INTERROMPIDA','APLICADA'));
