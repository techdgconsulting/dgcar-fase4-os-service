CREATE SEQUENCE os_numero_sequencia AS BIGINT;

CREATE FUNCTION os_proximo_numero(ano INTEGER) RETURNS TEXT
LANGUAGE SQL VOLATILE AS $$
  SELECT 'OS-' || ano::text || '-' || lpad(n::text, greatest(5, length(n::text)), '0')
  FROM (SELECT nextval('os_numero_sequencia') AS n) sequencia;
$$;

ALTER TABLE os_ordens ADD COLUMN numero VARCHAR(40);

UPDATE os_ordens o SET numero=os_proximo_numero(
  COALESCE((SELECT EXTRACT(YEAR FROM min(h.registrado_em) AT TIME ZONE 'America/Sao_Paulo')::integer
            FROM os_sagas s JOIN os_historico h ON h.saga_id=s.id AND h.versao=0
            WHERE s.ordem_id=o.id),
           EXTRACT(YEAR FROM CURRENT_TIMESTAMP AT TIME ZONE 'America/Sao_Paulo')::integer)
);

ALTER TABLE os_ordens ALTER COLUMN numero SET DEFAULT os_proximo_numero(EXTRACT(YEAR FROM CURRENT_TIMESTAMP AT TIME ZONE 'America/Sao_Paulo')::integer);
ALTER TABLE os_ordens ALTER COLUMN numero SET NOT NULL;
ALTER TABLE os_ordens ADD CONSTRAINT os_numero_unico UNIQUE (numero);
