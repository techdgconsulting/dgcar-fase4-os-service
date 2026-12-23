package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;

/** Correlaciona a fotografia à consulta ativa e avança o orçamento na mesma transação. */
public final class RespostaPrecosRepository {
    private static final ObjectMapper JSON=new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private final DataSource banco;
    public RespostaPrecosRepository(DataSource banco){this.banco=java.util.Objects.requireNonNull(banco);}
    public void receber(JsonNode n)throws SQLException {
        UUID mensagem=UUID.fromString(n.path("messageId").asText()),saga=UUID.fromString(n.path("sagaId").asText()),
            os=UUID.fromString(n.path("osId").asText()),causa=UUID.fromString(n.path("causationId").asText());
        var p=n.path("payload");UUID.fromString(p.path("operationId").asText());UUID.fromString(p.path("diagnosticoId").asText());
        if(!p.path("completo").isBoolean() || !p.path("itens").isArray() || !p.path("indisponiveis").isArray())throw new IllegalArgumentException("Resposta de preços inválida");
        var recebidos=new HashMap<String,Integer>();
        for(var i:p.path("itens"))validarItem(i,recebidos,true);
        for(var i:p.path("indisponiveis"))validarItem(i,recebidos,false);
        if(recebidos.isEmpty()||recebidos.size()>1000 || p.path("completo").booleanValue()!=p.path("indisponiveis").isEmpty())throw new IllegalArgumentException("Lista de preços inválida");
        try(var c=banco.getConnection()){c.setAutoCommit(false);
            try {
                try(var q=c.prepareStatement("INSERT INTO os_precos_recebidos(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){
                    q.setObject(1,mensagem);q.setString(2,n.toString());
                    if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_precos_recebidos WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Mensagem conflitante");}}c.commit();return;}
                }
                JsonNode consulta=null;long versaoSaga=0;int versaoOrcamento=1;
                try(var q=c.prepareStatement("""
                    SELECT b.payload::text,s.versao,s.diagnostico_orcamento_versao FROM os_sagas s JOIN os_outbox b ON b.id=s.solicitacao_precos_id
                    WHERE s.id=? AND s.ordem_id=? AND s.etapa='DIAGNOSTICO' AND b.id=? AND b.tipo='ConsultarPrecos'
                      AND b.correlation_id=? FOR UPDATE OF s
                    """)){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,causa);q.setString(4,n.path("correlationId").asText());try(var r=q.executeQuery()){if(r.next()){consulta=JSON.readTree(r.getString(1));versaoSaga=r.getLong(2);versaoOrcamento=r.getInt(3);}}}
                if(consulta==null || !consulta.path("operationId").asText().equals(p.path("operationId").asText()) || !consulta.path("diagnosticoId").asText().equals(p.path("diagnosticoId").asText()) || !refs(consulta.path("itens")).equals(recebidos)){c.commit();return;}
                try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_precos_recebidos WHERE conteudo->>'causationId'=? AND resultado IN ('ORCAMENTO_SOLICITADO','PRECO_INDISPONIVEL'))")){
                    q.setString(1,causa.toString());try(var r=q.executeQuery()){r.next();if(r.getBoolean(1)){c.commit();return;}}
                }
                var fotografias=new java.util.ArrayList<br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Linha>();
                if(versaoOrcamento==1)try(var q=c.prepareStatement("SELECT precos_iniciais::text FROM os_aberturas WHERE ordem_id=?")){q.setObject(1,os);try(var r=q.executeQuery()){if(r.next())adicionarFotografias(fotografias,JSON.readTree(r.getString(1)));}}
                try(var q=c.prepareStatement("SELECT precos::text FROM os_itens_antes_diagnostico WHERE ordem_id=? AND saga_id=? AND orcamento_versao=? ORDER BY ordem_registro")){q.setObject(1,os);q.setObject(2,saga);q.setInt(3,versaoOrcamento);try(var r=q.executeQuery()){while(r.next())adicionarFotografias(fotografias,JSON.readTree(r.getString(1)));}}
                try(var q=c.prepareStatement("SELECT precos::text FROM os_itens_diagnostico_pendente WHERE diagnostico_mensagem_id=(SELECT causation_id FROM os_outbox WHERE id=?) AND ordem_id=? AND saga_id=?")){q.setObject(1,causa);q.setObject(2,os);q.setObject(3,saga);try(var r=q.executeQuery()){if(r.next()&&r.getString(1)!=null)adicionarFotografias(fotografias,JSON.readTree(r.getString(1)));}}
                var quantidades=new java.util.LinkedHashMap<br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Referencia,Integer>();for(var i:consulta.path("itens"))quantidades.put(referencia(i),i.path("quantidade").intValue());
                var atuais=new HashMap<br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Referencia,br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Preco>();for(var i:p.path("itens"))atuais.put(referencia(i),new br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Preco(i.path("descricao").textValue(),i.path("precoUnitario").decimalValue()));
                java.util.List<br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Linha> distribuidas=null;try{distribuidas=br.com.dgcar.os.domain.DistribuicaoItensOrcamento.distribuir(fotografias,quantidades,atuais);}catch(IllegalArgumentException ex){if(!"Preço atual indisponível".equals(ex.getMessage()))throw ex;}
                String resultado;
                if(distribuidas==null)resultado="PRECO_INDISPONIVEL";
                else {
                    var payload=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString()).put("diagnosticoId",p.path("diagnosticoId").asText()).put("orcamentoVersao",versaoOrcamento);
                    var itens=payload.putArray("itens");
                    for(var linha:distribuidas)itens.addObject().put("tipo",linha.referencia().tipo()).put("referenciaId",linha.referencia().id()).put("quantidade",linha.quantidade()).put("descricao",linha.preco().descricao()).put("precoUnitario",linha.preco().valor());
                    if(payload.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8).length>60000){c.commit();return;}
                    UUID pedido=UUID.randomUUID();
                    try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_APROVACAO' WHERE id=? AND status='EM_DIAGNOSTICO'")){q.setObject(1,os);if(q.executeUpdate()!=1)throw new SQLException("Status da OS incompatível");}
                    try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='APROVACAO',versao=versao+1,solicitacao_orcamento_id=?,orcamento_esperado_id=NULL,orcamento_esperado_versao=NULL WHERE id=?")){q.setObject(1,pedido);q.setObject(2,saga);q.executeUpdate();}
                    try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,'PRECOS_CONSULTADOS','AGUARDANDO_APROVACAO','APROVACAO')")){q.setObject(1,saga);q.setLong(2,versaoSaga+1);q.executeUpdate();}
                    try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarOrcamento',CAST(? AS jsonb),'dgcar.comandos.v1','billing.orcamento.solicitar.v2',?,?,2)")){q.setObject(1,pedido);q.setObject(2,saga);q.setString(3,payload.toString());q.setString(4,n.path("correlationId").asText());q.setObject(5,mensagem);q.executeUpdate();}
                    resultado="ORCAMENTO_SOLICITADO";
                }
                try(var q=c.prepareStatement("UPDATE os_precos_recebidos SET resultado=? WHERE mensagem_id=?")){q.setString(1,resultado);q.setObject(2,mensagem);q.executeUpdate();}
                try(var q=c.prepareStatement("UPDATE os_diagnosticos_recebidos SET resultado=? WHERE mensagem_id=(SELECT causation_id FROM os_outbox WHERE id=?)")){q.setString(1,resultado);q.setObject(2,causa);q.executeUpdate();}
                c.commit();
            } catch(java.io.IOException e){c.rollback();throw new IllegalArgumentException("Consulta inválida",e);}
              catch(SQLException|RuntimeException e){c.rollback();throw e;}
        }
    }
    private static Map<String,Integer> refs(JsonNode itens){var m=new HashMap<String,Integer>();if(!itens.isArray())throw new IllegalArgumentException("Itens inválidos");for(var i:itens)validarItem(i,m,false);return m;}
    private static br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Referencia referencia(JsonNode i){return new br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Referencia(i.path("tipo").textValue(),i.path("referenciaId").longValue());}
    private static void adicionarFotografias(java.util.List<br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Linha> destino,JsonNode imagens){if(!imagens.isArray())throw new IllegalArgumentException("Fotografias inválidas");for(var i:imagens){var validado=JSON.createObjectNode().put("tipo",i.path("tipo").asText()).put("referenciaId",i.path("referenciaId").asLong()).put("quantidade",i.path("quantidade").asInt()).put("descricao",i.path("descricao").asText());validado.set("precoUnitario",i.path("valorUnitario"));validado.put("versaoCatalogo",i.path("versao").asLong());validarItem(validado,new HashMap<>(),true);destino.add(new br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Linha(referencia(validado),validado.path("quantidade").intValue(),new br.com.dgcar.os.domain.DistribuicaoItensOrcamento.Preco(validado.path("descricao").textValue(),validado.path("precoUnitario").decimalValue())));}}
    private static String chave(JsonNode item){return item.path("tipo").asText()+":"+item.path("referenciaId").longValue();}
    private static void validarItem(JsonNode i,Map<String,Integer> m,boolean preco){
        String tipo=i.path("tipo").asText();var id=i.path("referenciaId");var quantidade=i.path("quantidade");
        if((!tipo.equals("PECA")&&!tipo.equals("SERVICO"))||!id.isIntegralNumber()||!id.canConvertToLong()||id.longValue()<=0||!quantidade.isIntegralNumber()||!quantidade.canConvertToInt()||quantidade.intValue()<=0||m.putIfAbsent(tipo+":"+id.longValue(),quantidade.intValue())!=null)throw new IllegalArgumentException("Item inválido");
        if(preco){
            var v=i.path("precoUnitario");var versao=i.path("versaoCatalogo");
            if(!i.path("descricao").isTextual()||i.path("descricao").asText().isBlank()||!v.isNumber()||v.decimalValue().signum()<0||!versao.isIntegralNumber()||!versao.canConvertToLong()||versao.longValue()<=0)throw new IllegalArgumentException("Preço inválido");
            try{if(v.decimalValue().setScale(2,RoundingMode.UNNECESSARY).precision()>15)throw new IllegalArgumentException("Preço inválido");}catch(ArithmeticException e){throw new IllegalArgumentException("Preço inválido",e);}
        }
    }
}
