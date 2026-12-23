package br.com.dgcar.os.adapter;

import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

public final class RecebimentoDiagnosticoRepository {
    private static final com.fasterxml.jackson.databind.ObjectMapper JSON=new com.fasterxml.jackson.databind.ObjectMapper();
    private final DataSource ds;
    public RecebimentoDiagnosticoRepository(DataSource ds){this.ds=Objects.requireNonNull(ds);}
    public void registrar(UUID mensagem,UUID saga,UUID os,UUID causa,UUID operacao,String json)throws SQLException {
        try(var c=ds.getConnection()){c.setAutoCommit(false);
            try {
                try(var q=c.prepareStatement("INSERT INTO os_diagnosticos_recebidos(mensagem_id,saga_id,os_id,conteudo,resultado) VALUES (?,?,?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){
                    q.setObject(1,mensagem);q.setObject(2,saga);q.setObject(3,os);q.setString(4,json);
                    if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_diagnosticos_recebidos WHERE mensagem_id=?")){v.setString(1,json);v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Mensagem conflitante");}}c.commit();return;}
                }
                boolean valido;int versaoOrcamento=0;
                try(var q=c.prepareStatement("""
                    SELECT s.etapa='DIAGNOSTICO' AND s.ordem_id=? AND s.solicitacao_diagnostico_id=? AND s.solicitacao_precos_id IS NULL
                      AND EXISTS(SELECT 1 FROM os_outbox b WHERE b.id=? AND b.saga_id=s.id AND b.tipo='SolicitarDiagnostico' AND b.payload->>'operationId'=?),s.diagnostico_orcamento_versao
                    FROM os_sagas s WHERE s.id=? FOR UPDATE
                    """)){q.setObject(1,os);q.setObject(2,causa);q.setObject(3,causa);q.setString(4,operacao.toString());q.setObject(5,saga);try(var r=q.executeQuery()){valido=r.next()&&r.getBoolean(1);if(valido)versaoOrcamento=r.getInt(2);}}
                if(valido){
                    String iniciais="[]";try(var q=c.prepareStatement("SELECT (COALESCE((SELECT itens_iniciais FROM os_aberturas WHERE ordem_id=? AND ?=1),'[]'::jsonb) || COALESCE((SELECT jsonb_agg(i.item ORDER BY p.ordem_registro,i.ordinal) FROM os_itens_antes_diagnostico p CROSS JOIN LATERAL jsonb_array_elements(p.itens) WITH ORDINALITY AS i(item,ordinal) WHERE p.saga_id=? AND p.ordem_id=? AND p.orcamento_versao=?),'[]'::jsonb))::text")){q.setObject(1,os);q.setInt(2,versaoOrcamento);q.setObject(3,saga);q.setObject(4,os);q.setInt(5,versaoOrcamento);try(var r=q.executeQuery()){r.next();iniciais=r.getString(1);}}
                    final String itens;try{var combinados=combinar(JSON.readTree(iniciais),JSON.readTree(json).path("payload").path("itens"));if(combinados.isEmpty()){try(var q=c.prepareStatement("UPDATE os_diagnosticos_recebidos SET resultado='AGUARDANDO_ITENS' WHERE mensagem_id=?")){q.setObject(1,mensagem);q.executeUpdate();}c.commit();return;}itens=combinados.toString();}catch(java.io.IOException ex){throw new SQLException("Dados de diagnóstico inválidos",ex);}
                    UUID consulta=UUID.randomUUID(), consultaOperacao=UUID.randomUUID();
                    try(var q=c.prepareStatement("UPDATE os_diagnosticos_recebidos SET resultado='AGUARDANDO_PRECOS' WHERE mensagem_id=?")){q.setObject(1,mensagem);q.executeUpdate();}
                    try(var q=c.prepareStatement("""
                        INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
                        SELECT ?,?,'ConsultarPrecos',jsonb_build_object('operationId',?::text,'diagnosticoId',conteudo->'payload'->>'diagnosticoId','itens',CAST(? AS jsonb)),
                            'dgcar.comandos.v1','catalog.precos.consultar.v2',conteudo->>'correlationId',mensagem_id,2
                        FROM os_diagnosticos_recebidos WHERE mensagem_id=?
                        """)){q.setObject(1,consulta);q.setObject(2,saga);q.setString(3,consultaOperacao.toString());q.setString(4,itens);q.setObject(5,mensagem);q.executeUpdate();}
                    try(var q=c.prepareStatement("UPDATE os_sagas SET solicitacao_precos_id=? WHERE id=?")){q.setObject(1,consulta);q.setObject(2,saga);q.executeUpdate();}
                }
                c.commit();
            }catch(SQLException|RuntimeException e){try{c.rollback();}catch(SQLException x){e.addSuppressed(x);}throw e;}
        }
    }
    static com.fasterxml.jackson.databind.node.ArrayNode combinar(com.fasterxml.jackson.databind.JsonNode iniciais,com.fasterxml.jackson.databind.JsonNode diagnostico){
        if(!iniciais.isArray()||!diagnostico.isArray())throw new IllegalArgumentException("Itens inválidos");
        var combinados=new java.util.LinkedHashMap<String,com.fasterxml.jackson.databind.node.ObjectNode>();
        for(var item:iniciais){var normalizado=normalizar(item);String chave=chave(normalizado);var anterior=combinados.get(chave);if(anterior==null)combinados.put(chave,normalizado);else anterior.put("quantidade",Math.addExact(anterior.path("quantidade").intValue(),normalizado.path("quantidade").intValue()));}
        var vistos=new java.util.HashSet<String>();for(var item:diagnostico){var normalizado=normalizar(item);String chave=chave(normalizado);if(!vistos.add(chave))throw new IllegalArgumentException("Item de diagnóstico duplicado");combinados.put(chave,normalizado);}
        if(combinados.size()>1000)throw new IllegalArgumentException("Itens excedem limite da mensagem");var resultado=JSON.createArrayNode();combinados.values().forEach(resultado::add);return resultado;
    }
    private static com.fasterxml.jackson.databind.node.ObjectNode normalizar(com.fasterxml.jackson.databind.JsonNode item){
        var tipo=item.path("tipo");var id=item.path("referenciaId");var qtd=item.path("quantidade");
        if(!tipo.isTextual()||!("PECA".equals(tipo.textValue())||"SERVICO".equals(tipo.textValue()))||!id.isIntegralNumber()||!id.canConvertToLong()||id.longValue()<=0||!qtd.isIntegralNumber()||!qtd.canConvertToInt()||qtd.intValue()<=0)throw new IllegalArgumentException("Item inválido");
        return JSON.createObjectNode().put("tipo",tipo.textValue()).put("referenciaId",id.longValue()).put("quantidade",qtd.intValue());
    }
    private static String chave(com.fasterxml.jackson.databind.JsonNode item){return item.path("tipo").textValue()+":"+item.path("referenciaId").longValue();}
}
