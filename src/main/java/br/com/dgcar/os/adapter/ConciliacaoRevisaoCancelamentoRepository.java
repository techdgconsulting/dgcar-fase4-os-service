package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Concilia o consumo declarado e o saldo reservado antes da decisão financeira. */
public final class ConciliacaoRevisaoCancelamentoRepository {
 private static final ObjectMapper JSON=new ObjectMapper();
 private final DataSource db;
 public ConciliacaoRevisaoCancelamentoRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public boolean iniciar(UUID os,UUID operacao,UUID responsavel,String motivo)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);
  if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID cancelamento,saga,evidencia;long versao;String estado,etapa,status;
   try(var q=c.prepareStatement("SELECT x.operacao_id,x.saga_id,s.versao,x.estado,s.etapa,o.status,e.operacao_id FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id LEFT JOIN os_cancelamento_evidencias e ON e.cancelamento_id=x.operacao_id WHERE x.os_id=? FOR UPDATE OF x,s,o")){q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Cancelamento não encontrado");cancelamento=r.getObject(1,UUID.class);saga=r.getObject(2,UUID.class);versao=r.getLong(3);estado=r.getString(4);etapa=r.getString(5);status=r.getString(6);evidencia=r.getObject(7,UUID.class);}}
   try(var q=c.prepareStatement("SELECT cancelamento_id,responsavel_id,motivo FROM os_revisao_conciliacoes WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!cancelamento.equals(r.getObject(1,UUID.class))||!responsavel.equals(r.getObject(2,UUID.class))||!motivo.equals(r.getString(3)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   if(!"REVISAO_OPERACIONAL".equals(estado)||!"INTERRUPCAO_CANCELAMENTO".equals(etapa)||!"AGUARDANDO_PECAS".equals(status)||evidencia==null)throw new IllegalStateException("Conciliação não elegível");
   try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_cancelamento_interrupcoes WHERE cancelamento_id=? AND estado='PENDENTE') OR EXISTS(SELECT 1 FROM os_cancelamento_reservas WHERE cancelamento_id=?)")){q.setObject(1,cancelamento);q.setObject(2,cancelamento);try(var r=q.executeQuery()){r.next();if(r.getBoolean(1))throw new IllegalStateException("Operações pendentes ou concorrentes");}}
   try(var q=c.prepareStatement("INSERT INTO os_revisao_conciliacoes(operacao_id,cancelamento_id,responsavel_id,motivo) VALUES (?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,cancelamento);q.setObject(3,responsavel);q.setString(4,motivo);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_revisao_reservas(cancelamento_id,reserva_id,itens,estado) SELECT e.cancelamento_id,(i->>'reservaId')::uuid,i->'pecas','PENDENTE' FROM os_cancelamento_evidencias e CROSS JOIN LATERAL jsonb_array_elements(e.usos) i WHERE e.cancelamento_id=?")){q.setObject(1,cancelamento);if(q.executeUpdate()==0)throw new SQLException("Evidência sem reservas");}
   try(var q=c.prepareStatement("UPDATE os_cancelamentos SET estado='CONCILIANDO_ESTOQUE' WHERE operacao_id=?")){q.setObject(1,cancelamento);q.executeUpdate();}
   FechamentoRepository.transicao(c,saga,os,versao,"CONCILIACAO_CANCELAMENTO","AGUARDANDO_PECAS","CONCILIACAO_CANCELAMENTO_INICIADA");
   proxima(c,cancelamento,saga,os,versao+1,operacao);c.commit();return true;
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }
 public boolean pertence(UUID comando)throws SQLException{try(var c=db.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_revisao_comandos WHERE comando_id=?)")){q.setObject(1,comando);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
 private static com.fasterxml.jackson.databind.node.ArrayNode rejeicoes(JsonNode catalog, UUID comando, UUID movimento){
  if(catalog==null||!catalog.path("rejeicoes").isArray())throw new IllegalStateException("Evidências de rejeição indisponíveis");
  var relevantes=JSON.createArrayNode();
  for(var r:catalog.path("rejeicoes")){
   if(!r.isObject()||!r.path("mensagemId").isTextual()||!r.path("operacaoId").isTextual()||!r.path("comando").isObject()||!r.path("motivo").isTextual())throw new IllegalStateException("Evidência de rejeição inválida");
   try{UUID msg=UUID.fromString(r.path("mensagemId").asText()),op=UUID.fromString(r.path("operacaoId").asText());if(msg.equals(comando)||op.equals(movimento))relevantes.add(r);}
   catch(IllegalArgumentException ex){throw new IllegalStateException("Evidência de rejeição inválida",ex);}
  }
  return relevantes;
 }
 private static boolean bloqueioOperacional(Connection c,UUID comando)throws SQLException{
  try(var q=c.prepareStatement("SELECT decisao FROM os_revisoes_rejeicao_estoque WHERE comando_id=? ORDER BY sequencia DESC LIMIT 1")){q.setObject(1,comando);try(var r=q.executeQuery()){return r.next()&&"MANTER_BLOQUEADA".equals(r.getString(1));}}
 }
 public boolean revisarRejeicao(UUID os,UUID reserva,UUID operacao,UUID responsavel,String decisao,String motivo,JsonNode catalog)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(reserva);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);
  if(!"MANTER_BLOQUEADA".equals(decisao)&&!"AUTORIZAR_RETENTATIVA".equals(decisao))throw new IllegalArgumentException("Decisão inválida");
  if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID cancelamento,saga,comando,movimento;String conteudo;
   try(var q=c.prepareStatement("SELECT operacao_id,saga_id FROM os_cancelamentos WHERE os_id=? FOR UPDATE")){q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Cancelamento não encontrado");cancelamento=r.getObject(1,UUID.class);saga=r.getObject(2,UUID.class);}}
   try(var q=c.prepareStatement("SELECT cancelamento_id,reserva_id,responsavel_id,decisao,motivo FROM os_revisoes_rejeicao_estoque WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!cancelamento.equals(r.getObject(1,UUID.class))||!reserva.equals(r.getObject(2,UUID.class))||!responsavel.equals(r.getObject(3,UUID.class))||!decisao.equals(r.getString(4))||!motivo.equals(r.getString(5)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   try(var q=c.prepareStatement("""
    SELECT b.id,b.payload->>'operationId',jsonb_build_object('messageId',b.id,'type',b.tipo,'version',b.versao,'occurredAt',b.criado_em,'correlationId',b.correlation_id,'causationId',b.causation_id,'sagaId',b.saga_id,'osId',s.ordem_id,'payload',b.payload)::text
    FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id JOIN os_revisao_reservas r ON r.cancelamento_id=x.operacao_id JOIN os_revisao_comandos k ON k.cancelamento_id=x.operacao_id AND k.comando_id=r.comando_ativo JOIN os_outbox b ON b.id=k.comando_id
    WHERE x.operacao_id=? AND r.reserva_id=? AND x.estado='CONCILIANDO_ESTOQUE' AND s.etapa='CONCILIACAO_CANCELAMENTO' AND o.status='AGUARDANDO_PECAS' AND b.saga_id=x.saga_id AND b.versao=2 AND b.exchange='dgcar.comandos.v1' AND b.correlation_id=x.operacao_id::text AND b.payload->>'reservaId'=r.reserva_id::text AND ((r.estado='BAIXANDO' AND b.tipo='RegistrarUsoPecas' AND b.routing_key='catalog.reserva.usar.v2' AND b.payload->'itens'=r.itens) OR (r.estado='LIBERANDO' AND b.tipo='LiberarReserva' AND b.routing_key='catalog.reserva.liberar.v2')) FOR UPDATE OF x,s,o,r,b
    """)){q.setObject(1,cancelamento);q.setObject(2,reserva);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Comando não elegível");comando=r.getObject(1,UUID.class);movimento=UUID.fromString(r.getString(2));conteudo=r.getString(3);}}
   if(catalog==null||!catalog.isObject()||!reserva.toString().equals(catalog.path("reservaId").asText())||!os.toString().equals(catalog.path("osId").asText())||!saga.toString().equals(catalog.path("sagaId").asText())||!"RESERVADA".equals(catalog.path("resultado").asText())||!catalog.path("movimentos").isArray())throw new IllegalStateException("Reserva incompatível no Catalog");
   var evidencias=rejeicoes(catalog,comando,movimento);if(evidencias.isEmpty())throw new IllegalStateException("Não há rejeição para o comando ativo");
   try(var q=c.prepareStatement("INSERT INTO os_revisoes_rejeicao_estoque(operacao_id,cancelamento_id,reserva_id,comando_id,responsavel_id,decisao,motivo,evidencias,fotografia_catalog,comando) VALUES (?,?,?,?,?,?,?,CAST(? AS jsonb),CAST(? AS jsonb),CAST(? AS jsonb))")){q.setObject(1,operacao);q.setObject(2,cancelamento);q.setObject(3,reserva);q.setObject(4,comando);q.setObject(5,responsavel);q.setString(6,decisao);q.setString(7,motivo);q.setString(8,evidencias.toString());q.setString(9,catalog.toString());q.setString(10,conteudo);q.executeUpdate();}c.commit();return true;
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }
 public boolean retentar(UUID os,UUID reserva,UUID operacao,UUID responsavel,String motivo,JsonNode catalog)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(reserva);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID cancelamento,saga,comando,movimento;boolean publicado;
   try(var q=c.prepareStatement("SELECT x.operacao_id,x.saga_id FROM os_cancelamentos x WHERE x.os_id=? FOR UPDATE")){q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Cancelamento não encontrado");cancelamento=r.getObject(1,UUID.class);saga=r.getObject(2,UUID.class);}}
   try(var q=c.prepareStatement("SELECT cancelamento_id,reserva_id,responsavel_id,motivo FROM os_retentativas_revisao_estoque WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!cancelamento.equals(r.getObject(1,UUID.class))||!reserva.equals(r.getObject(2,UUID.class))||!responsavel.equals(r.getObject(3,UUID.class))||!motivo.equals(r.getString(4)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   try(var q=c.prepareStatement("""
    SELECT b.id,b.payload->>'operationId',b.publicado_em IS NOT NULL FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id JOIN os_revisao_reservas r ON r.cancelamento_id=x.operacao_id JOIN os_revisao_comandos k ON k.cancelamento_id=x.operacao_id AND k.comando_id=r.comando_ativo JOIN os_outbox b ON b.id=k.comando_id
    WHERE x.operacao_id=? AND r.reserva_id=? AND x.estado='CONCILIANDO_ESTOQUE' AND s.etapa='CONCILIACAO_CANCELAMENTO' AND o.status='AGUARDANDO_PECAS' AND b.saga_id=x.saga_id AND b.versao=2 AND b.exchange='dgcar.comandos.v1' AND b.correlation_id=x.operacao_id::text AND b.payload->>'reservaId'=r.reserva_id::text AND ((r.estado='BAIXANDO' AND b.tipo='RegistrarUsoPecas' AND b.routing_key='catalog.reserva.usar.v2' AND b.payload->'itens'=r.itens) OR (r.estado='LIBERANDO' AND b.tipo='LiberarReserva' AND b.routing_key='catalog.reserva.liberar.v2')) FOR UPDATE OF x,s,o,r,b
    """)){q.setObject(1,cancelamento);q.setObject(2,reserva);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Comando não elegível");comando=r.getObject(1,UUID.class);movimento=UUID.fromString(r.getString(2));publicado=r.getBoolean(3);}}
   if(!catalog.isObject()||!reserva.toString().equals(catalog.path("reservaId").asText())||!os.toString().equals(catalog.path("osId").asText())||!saga.toString().equals(catalog.path("sagaId").asText())||!"RESERVADA".equals(catalog.path("resultado").asText())||!catalog.path("movimentos").isArray())throw new IllegalStateException("Reserva incompatível no Catalog");
   for(var m:catalog.path("movimentos"))if(movimento.toString().equals(m.path("operacaoId").asText()))throw new IllegalStateException("Movimento já registrado; confira o resultado no Catalog");
   var evidencias=rejeicoes(catalog,comando,movimento);UUID revisao=null;
   try(var q=c.prepareStatement("SELECT operacao_id,decisao,evidencias=CAST(? AS jsonb),EXISTS(SELECT 1 FROM os_retentativas_revisao_estoque t WHERE t.revisao_id=z.operacao_id) FROM os_revisoes_rejeicao_estoque z WHERE comando_id=? ORDER BY sequencia DESC LIMIT 1")){q.setString(1,evidencias.toString());q.setObject(2,comando);try(var r=q.executeQuery()){boolean existe=r.next();if(!evidencias.isEmpty()||existe){if(!existe||!"AUTORIZAR_RETENTATIVA".equals(r.getString(2))||!r.getBoolean(3)||r.getBoolean(4))throw new IllegalStateException("Rejeição exige nova conferência operacional");revisao=r.getObject(1,UUID.class);}}}
   if(!publicado)throw new IllegalStateException("Comando já está pendente de publicação");
   try(var q=c.prepareStatement("INSERT INTO os_retentativas_revisao_estoque(operacao_id,cancelamento_id,reserva_id,responsavel_id,motivo,comando_id,revisao_id) VALUES (?,?,?,?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,cancelamento);q.setObject(3,reserva);q.setObject(4,responsavel);q.setString(5,motivo);q.setObject(6,comando);q.setObject(7,revisao);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_outbox SET publicado_em=NULL WHERE id=? AND publicado_em IS NOT NULL")){q.setObject(1,comando);if(q.executeUpdate()!=1)throw new SQLException("Comando não elegível");}c.commit();return true;
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }
 public boolean recuperar(UUID os,UUID reserva,UUID operacao,UUID responsavel,String motivo,JsonNode catalog)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(reserva);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID cancelamento,saga,comando,opMov;long versao;String estado,tipo;JsonNode itens;
   try(var q=c.prepareStatement("""
    SELECT x.operacao_id,x.saga_id,s.versao,r.estado,b.id,b.payload->>'operationId',b.tipo,b.payload->'itens' FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id JOIN os_revisao_reservas r ON r.cancelamento_id=x.operacao_id JOIN os_revisao_comandos k ON k.comando_id=r.comando_ativo AND k.cancelamento_id=x.operacao_id JOIN os_outbox b ON b.id=k.comando_id
    WHERE x.os_id=? AND r.reserva_id=? AND x.estado='CONCILIANDO_ESTOQUE' AND s.etapa='CONCILIACAO_CANCELAMENTO' AND o.status='AGUARDANDO_PECAS' AND b.saga_id=s.id AND b.correlation_id=x.operacao_id::text AND b.payload->>'reservaId'=r.reserva_id::text AND ((r.estado='BAIXANDO' AND b.tipo='RegistrarUsoPecas' AND b.payload->'itens'=r.itens) OR (r.estado='LIBERANDO' AND b.tipo='LiberarReserva')) FOR UPDATE OF x,s,o,r
    """)){q.setObject(1,os);q.setObject(2,reserva);try(var r=q.executeQuery()){if(!r.next()){
      try(var v=c.prepareStatement("SELECT z.reserva_id,z.responsavel_id,z.motivo,x.os_id FROM os_recuperacoes_revisao_estoque z JOIN os_cancelamentos x ON x.operacao_id=z.cancelamento_id WHERE z.operacao_id=?")){v.setObject(1,operacao);try(var a=v.executeQuery()){if(a.next()&&reserva.equals(a.getObject(1,UUID.class))&&responsavel.equals(a.getObject(2,UUID.class))&&motivo.equals(a.getString(3))&&os.equals(a.getObject(4,UUID.class))){c.commit();return false;}}}throw new IllegalStateException("Reserva não elegível");}
     cancelamento=r.getObject(1,UUID.class);saga=r.getObject(2,UUID.class);versao=r.getLong(3);estado=r.getString(4);comando=r.getObject(5,UUID.class);opMov=UUID.fromString(r.getString(6));tipo=r.getString(7);try{itens=r.getString(8)==null?null:JSON.readTree(r.getString(8));}catch(java.io.IOException ex){throw new SQLException(ex);}}}
   try(var q=c.prepareStatement("SELECT cancelamento_id,reserva_id,responsavel_id,motivo FROM os_recuperacoes_revisao_estoque WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!cancelamento.equals(r.getObject(1,UUID.class))||!reserva.equals(r.getObject(2,UUID.class))||!responsavel.equals(r.getObject(3,UUID.class))||!motivo.equals(r.getString(4)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   if(bloqueioOperacional(c,comando))throw new IllegalStateException("Revisão mantém o comando bloqueado");
   if(!catalog.isObject()||!reserva.toString().equals(catalog.path("reservaId").asText())||!os.toString().equals(catalog.path("osId").asText())||!saga.toString().equals(catalog.path("sagaId").asText())||!"RESERVADA".equals(catalog.path("resultado").asText())||!catalog.path("movimentos").isArray())throw new IllegalStateException("Reserva incompatível no Catalog");
   JsonNode movimento=null;for(var m:catalog.path("movimentos"))if(opMov.toString().equals(m.path("operacaoId").asText())){if(movimento!=null)throw new IllegalStateException("Movimentos ambíguos");movimento=m;}
   boolean baixa="BAIXANDO".equals(estado);if(movimento==null||!movimento.path("concluida").isBoolean()||!movimento.path("concluida").booleanValue()||!(baixa?"CONSUMO":"LIBERACAO").equals(movimento.path("tipo").asText()))throw new IllegalStateException("Movimento não confirmado");
   var e=movimento.path("evento");var p=e.path("payload");if(!e.isObject()||!(baixa?"PecasBaixadas":"ReservaLiberada").equals(e.path("type").asText())||e.path("version").asInt()!=2||!comando.toString().equals(e.path("causationId").asText())||!cancelamento.toString().equals(e.path("correlationId").asText())||!saga.toString().equals(e.path("sagaId").asText())||!os.toString().equals(e.path("osId").asText())||!reserva.toString().equals(p.path("reservaId").asText())||!opMov.toString().equals(p.path("operationId").asText())||(baixa&&!Objects.equals(itens,p.path("itens"))))throw new IllegalStateException("Evento incompatível no Catalog");UUID evento=UUID.fromString(e.path("messageId").asText());
   try(var q=c.prepareStatement("INSERT INTO os_inbox_revisao_cancelamento(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){q.setObject(1,evento);q.setString(2,e.toString());q.executeUpdate();}try(var q=c.prepareStatement("UPDATE os_inbox_revisao_cancelamento SET resultado='APLICADA' WHERE mensagem_id=? AND conteudo=CAST(? AS jsonb) AND resultado='RECONCILIAR'")){q.setObject(1,evento);q.setString(2,e.toString());if(q.executeUpdate()!=1)throw new IllegalStateException("Evento conflitante ou aplicado");}
   try(var q=c.prepareStatement("INSERT INTO os_recuperacoes_revisao_estoque(operacao_id,cancelamento_id,reserva_id,responsavel_id,motivo,evento_id) VALUES (?,?,?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,cancelamento);q.setObject(3,reserva);q.setObject(4,responsavel);q.setString(5,motivo);q.setObject(6,evento);q.executeUpdate();}
   if(baixa)enviar(c,cancelamento,saga,reserva,"LiberarReserva",JSON.createObjectNode(),evento);else{try(var q=c.prepareStatement("UPDATE os_revisao_reservas SET estado='LIBERADA',comando_ativo=NULL WHERE cancelamento_id=? AND reserva_id=?")){q.setObject(1,cancelamento);q.setObject(2,reserva);q.executeUpdate();}proxima(c,cancelamento,saga,os,versao,evento);}c.commit();return true;
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }
 public void receber(JsonNode n)throws SQLException{
  UUID mensagem=id(n,"messageId"),saga=id(n,"sagaId"),os=id(n,"osId"),causa=id(n,"causationId"),reserva=id(n.path("payload"),"reservaId"),operacao=id(n.path("payload"),"operationId");var p=n.path("payload");String tipo=n.path("type").asText();
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   try(var q=c.prepareStatement("INSERT INTO os_inbox_revisao_cancelamento(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")){q.setObject(1,mensagem);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_inbox_revisao_cancelamento WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Evento conflitante");}}c.commit();return;}}
   UUID cancelamento;long versao;String estado;
   try(var q=c.prepareStatement("""
    SELECT x.operacao_id,s.versao,r.estado FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id
    JOIN os_revisao_reservas r ON r.cancelamento_id=x.operacao_id JOIN os_revisao_comandos k ON k.comando_id=r.comando_ativo AND k.cancelamento_id=x.operacao_id JOIN os_outbox b ON b.id=k.comando_id
    WHERE x.saga_id=? AND x.os_id=? AND x.estado='CONCILIANDO_ESTOQUE' AND s.etapa='CONCILIACAO_CANCELAMENTO' AND o.status='AGUARDANDO_PECAS'
    AND r.reserva_id=? AND b.id=? AND b.saga_id=s.id AND b.payload->>'operationId'=? AND b.payload->>'reservaId'=? AND b.correlation_id=?
    AND ((r.estado='BAIXANDO' AND ?='PecasBaixadas' AND b.tipo='RegistrarUsoPecas' AND b.payload->'itens'=CAST(? AS jsonb)) OR (r.estado='LIBERANDO' AND ?='ReservaLiberada' AND b.tipo='LiberarReserva')) FOR UPDATE OF x,s,o,r
    """)){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,reserva);q.setObject(4,causa);q.setString(5,operacao.toString());q.setString(6,reserva.toString());q.setString(7,n.path("correlationId").asText());q.setString(8,tipo);q.setString(9,p.path("itens").toString());q.setString(10,tipo);try(var r=q.executeQuery()){if(!r.next()){c.commit();return;}cancelamento=r.getObject(1,UUID.class);versao=r.getLong(2);estado=r.getString(3);}}
   if(bloqueioOperacional(c,causa)){c.commit();return;}
   try(var q=c.prepareStatement("UPDATE os_inbox_revisao_cancelamento SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,mensagem);q.executeUpdate();}
   if("BAIXANDO".equals(estado))enviar(c,cancelamento,saga,reserva,"LiberarReserva",JSON.createObjectNode(),mensagem);
   else{try(var q=c.prepareStatement("UPDATE os_revisao_reservas SET estado='LIBERADA',comando_ativo=NULL WHERE cancelamento_id=? AND reserva_id=?")){q.setObject(1,cancelamento);q.setObject(2,reserva);q.executeUpdate();}proxima(c,cancelamento,saga,os,versao,mensagem);}
   c.commit();
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }
 private static void proxima(Connection c,UUID cancelamento,UUID saga,UUID os,long versao,UUID causa)throws SQLException{
  UUID reserva=null;JsonNode itens=null;try(var q=c.prepareStatement("SELECT reserva_id,itens FROM os_revisao_reservas WHERE cancelamento_id=? AND estado='PENDENTE' ORDER BY reserva_id LIMIT 1 FOR UPDATE")){q.setObject(1,cancelamento);try(var r=q.executeQuery()){if(r.next()){reserva=r.getObject(1,UUID.class);try{itens=JSON.readTree(r.getString(2));}catch(java.io.IOException ex){throw new SQLException(ex);}}}}
  if(reserva==null){try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_revisao_reservas WHERE cancelamento_id=? AND estado<>'LIBERADA')")){q.setObject(1,cancelamento);try(var r=q.executeQuery()){r.next();if(r.getBoolean(1))throw new SQLException("Conciliação ainda pendente");}}try(var q=c.prepareStatement("UPDATE os_cancelamentos SET estado='AGUARDANDO_DECISAO_FINANCEIRA' WHERE operacao_id=?")){q.setObject(1,cancelamento);q.executeUpdate();}FechamentoRepository.transicao(c,saga,os,versao,"DECISAO_FINANCEIRA_CANCELAMENTO","AGUARDANDO_PECAS","CONCILIACAO_CANCELAMENTO_CONCLUIDA");return;}
  var payload=JSON.createObjectNode();String tipo=itens.isEmpty()?"LiberarReserva":"RegistrarUsoPecas";if(!itens.isEmpty())payload.set("itens",itens);enviar(c,cancelamento,saga,reserva,tipo,payload,causa);
 }
 private static void enviar(Connection c,UUID cancelamento,UUID saga,UUID reserva,String tipo,com.fasterxml.jackson.databind.node.ObjectNode payload,UUID causa)throws SQLException{
  payload.put("operationId",UUID.randomUUID().toString()).put("reservaId",reserva.toString());boolean baixa="RegistrarUsoPecas".equals(tipo);UUID comando=FechamentoRepository.enviar(c,saga,tipo,baixa?"catalog.reserva.usar.v2":"catalog.reserva.liberar.v2",cancelamento.toString(),causa,payload);
  try(var q=c.prepareStatement("INSERT INTO os_revisao_comandos(comando_id,cancelamento_id) VALUES (?,?)")){q.setObject(1,comando);q.setObject(2,cancelamento);q.executeUpdate();}
  try(var q=c.prepareStatement("UPDATE os_revisao_reservas SET estado=?,comando_ativo=? WHERE cancelamento_id=? AND reserva_id=?")){q.setString(1,baixa?"BAIXANDO":"LIBERANDO");q.setObject(2,comando);q.setObject(3,cancelamento);q.setObject(4,reserva);if(q.executeUpdate()!=1)throw new SQLException("Reserva não encontrada");}
 }
 private static UUID id(JsonNode n,String campo){return UUID.fromString(n.path(campo).asText());}
}
