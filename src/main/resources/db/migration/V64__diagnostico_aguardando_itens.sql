ALTER TABLE os_diagnosticos_recebidos DROP CONSTRAINT os_diagnosticos_recebidos_resultado_check;
ALTER TABLE os_diagnosticos_recebidos ADD CONSTRAINT os_diagnosticos_recebidos_resultado_check
    CHECK (resultado IN ('AGUARDANDO_PRECOS','PRECO_INDISPONIVEL','ORCAMENTO_SOLICITADO','RECONCILIAR','AGUARDANDO_ITENS'));
