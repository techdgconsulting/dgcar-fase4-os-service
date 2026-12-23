package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;

/** Prepara, na transação do OS, uma barreira de pausa para a recuperação v2. */
public final class PreparacaoRecuperacaoV2Repository {
 private static final com.fasterxml.jackson.databind.ObjectMapper JSON=new com.fasterxml.jackson.databind.ObjectMapper();
 public void iniciar(Connection c,UUID saga,UUID os,UUID complemento,UUID atual,UUID conclusao,UUID operacao,UUID responsavel,String motivo)throws SQLException {
  Objects.requireNonNull(c);Objects.requireNonNull(saga);Objects.requireNonNull(os);Objects.requireNonNull(complemento);Objects.requireNonNull(atual);Objects.requireNonNull(conclusao);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);
  if(c.getAutoCommit())throw new IllegalArgumentException("Preparação exige transação local");
  if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  try(var q=c.prepareStatement("""
   SELECT 1 FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id
    JOIN os_diagnosticos_complementares d ON d.saga_id=s.id AND d.comando_id=s.solicitacao_diagnostico_id
    JOIN os_complemento_pausas p ON p.complemento_id=d.operacao_id AND p.execucao_id=s.solicitacao_execucao AND p.estado='RECUSADA'
    JOIN os_inbox_pausas ip ON ip.mensagem_id=p.evento_id AND ip.resultado='APLICADA'
    JOIN os_inbox_fechamento i ON i.mensagem_id=? AND i.resultado='RECONCILIAR'
    JOIN os_outbox b ON b.saga_id=s.id AND b.id::text=i.conteudo->>'causationId' AND b.tipo='SolicitarExecucao'
   WHERE s.id=? AND o.id=? AND d.operacao_id=? AND s.solicitacao_execucao=? AND s.etapa='REVISAO_PAUSA_COMPLEMENTO' AND o.status='AGUARDANDO_CONCILIACAO'
    AND ip.conteudo->>'type'='PausaRecusada' AND ip.conteudo->>'sagaId'=s.id::text AND ip.conteudo->>'osId'=o.id::text
    AND ip.conteudo->>'causationId'=p.comando_id::text AND ip.conteudo->>'correlationId'=d.operacao_id::text
    AND ip.conteudo->'payload'->>'executionOperationId'=p.execucao_id::text AND ip.conteudo->'payload'->>'motivo'='EXECUCAO_CONCLUIDA'
    AND i.conteudo->>'type'='ExecucaoConcluida' AND i.conteudo->>'version'='2' AND i.conteudo->>'sagaId'=s.id::text AND i.conteudo->>'osId'=o.id::text
    AND i.conteudo->'payload'->>'operationId'=s.solicitacao_execucao::text AND b.payload->>'operationId'=s.solicitacao_execucao::text
    AND b.correlation_id=i.conteudo->>'correlationId' AND b.payload->>'orcamentoId'=i.conteudo->'payload'->>'orcamentoId'
    AND b.payload->>'orcamentoVersao'=i.conteudo->'payload'->>'orcamentoVersao'
    AND b.payload->>'reservaId' IS NOT DISTINCT FROM i.conteudo->'payload'->>'reservaId'
    AND EXISTS(SELECT 1 FROM os_inbox_aceite_execucao a WHERE a.resultado='APLICADA' AND a.conteudo->>'causationId'=b.id::text)
    AND NOT EXISTS(SELECT 1 FROM os_complemento_pausas x WHERE x.complemento_id=d.operacao_id AND x.execucao_id<>p.execucao_id AND x.estado<>'RETOMADA')
    AND NOT EXISTS(SELECT 1 FROM os_outbox t WHERE t.saga_id=s.id AND t.tipo='SolicitarExecucao' AND NOT EXISTS(SELECT 1 FROM os_complemento_pausas x WHERE x.complemento_id=d.operacao_id AND x.execucao_id::text=t.payload->>'operationId'))
    AND NOT EXISTS(SELECT 1 FROM os_inbox_fechamento x WHERE x.mensagem_id<>i.mensagem_id AND x.conteudo->>'type'='ExecucaoConcluida' AND x.conteudo->>'sagaId'=s.id::text AND x.conteudo->>'osId'=o.id::text)
    AND NOT EXISTS(SELECT 1 FROM os_cancelamentos x WHERE x.saga_id=s.id)
    AND NOT EXISTS(SELECT 1 FROM os_fechamentos x WHERE x.saga_id=s.id)
    AND NOT EXISTS(SELECT 1 FROM os_fechamentos_multiplos x WHERE x.saga_id=s.id)
   FOR UPDATE OF s,o,i
   """)){q.setObject(1,conclusao);q.setObject(2,saga);q.setObject(3,os);q.setObject(4,complemento);q.setObject(5,atual);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Evidências ou estados incompatíveis com preparação v2");}}
  try(var q=c.prepareStatement("SELECT operacao_id,saga_id,os_id,conclusao_id,responsavel_id,motivo FROM os_preparacoes_recuperacao_v2 WHERE complemento_id=?")){
   q.setObject(1,complemento);try(var r=q.executeQuery()){if(r.next()){
    if(operacao.equals(r.getObject(1,UUID.class))&&saga.equals(r.getObject(2,UUID.class))&&os.equals(r.getObject(3,UUID.class))&&conclusao.equals(r.getObject(4,UUID.class))&&responsavel.equals(r.getObject(5,UUID.class))&&motivo.equals(r.getString(6)))return;
    throw new IllegalStateException("Preparação já registrada com dados diferentes");
   }}
  }
  validarPlano(c,conclusao);
  try(var q=c.prepareStatement("INSERT INTO os_preparacoes_recuperacao_v2(operacao_id,saga_id,os_id,complemento_id,conclusao_id,responsavel_id,motivo,estado) VALUES (?,?,?,?,?,?,?,'PENDENTE')")){q.setObject(1,operacao);q.setObject(2,saga);q.setObject(3,os);q.setObject(4,complemento);q.setObject(5,conclusao);q.setObject(6,responsavel);q.setString(7,motivo);q.executeUpdate();}
  try(var q=c.prepareStatement("SELECT execucao_id FROM os_complemento_pausas WHERE complemento_id=? AND execucao_id<>? AND estado='RETOMADA' ORDER BY execucao_id")){q.setObject(1,complemento);q.setObject(2,atual);try(var r=q.executeQuery()){while(r.next()){
   UUID execucao=r.getObject(1,UUID.class),comando=UUID.randomUUID();
   try(var p=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarPausa',jsonb_build_object('executionOperationId',?::text),'dgcar.comandos.v1','execution.pausa.solicitar.v1',?,?,1)")){p.setObject(1,comando);p.setObject(2,saga);p.setString(3,execucao.toString());p.setString(4,operacao.toString());p.setObject(5,operacao);p.executeUpdate();}
   try(var p=c.prepareStatement("INSERT INTO os_preparacao_pausas_v2(preparacao_id,execucao_id,comando_id,estado) VALUES (?,?,?,'PENDENTE')")){p.setObject(1,operacao);p.setObject(2,execucao);p.setObject(3,comando);p.executeUpdate();}
  }}}
  try(var q=c.prepareStatement("UPDATE os_preparacoes_recuperacao_v2 SET estado='INTERROMPIDA' WHERE operacao_id=? AND NOT EXISTS(SELECT 1 FROM os_preparacao_pausas_v2 WHERE preparacao_id=?)")){q.setObject(1,operacao);q.setObject(2,operacao);q.executeUpdate();}
 }
 static JsonNode validarPlano(Connection c,UUID conclusao)throws SQLException {
  try(var q=c.prepareStatement("SELECT conteudo::text FROM os_inbox_fechamento WHERE mensagem_id=? AND resultado='RECONCILIAR' FOR UPDATE")){
   q.setObject(1,conclusao);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Conclusão indisponível");
    try{var evento=JSON.readTree(r.getString(1));FechamentoMultiplasRepository.calcularPlano(c,evento);return evento;}
    catch(java.io.IOException e){throw new SQLException("Conclusão inválida",e);}
   }
  }
 }
 static boolean receber(Connection c,JsonNode n,UUID mensagem,UUID saga,UUID os,UUID causa,UUID execucao)throws SQLException {
  String tipo=n.path("type").asText();
  // Serializa respostas distintas da mesma preparação antes de avaliar a barreira.
  try(var lock=c.prepareStatement("SELECT r.operacao_id FROM os_preparacoes_recuperacao_v2 r JOIN os_preparacao_pausas_v2 p ON p.preparacao_id=r.operacao_id WHERE r.saga_id=? AND r.os_id=? AND p.comando_id=? FOR UPDATE OF r")){
   lock.setObject(1,saga);lock.setObject(2,os);lock.setObject(3,causa);
   try(var r=lock.executeQuery()){if(!r.next())return false;}
  }
  try(var q=c.prepareStatement("""
   UPDATE os_preparacao_pausas_v2 p SET estado=?,evento_id=? FROM os_preparacoes_recuperacao_v2 r,os_outbox b
   WHERE p.preparacao_id=r.operacao_id AND p.comando_id=b.id AND r.saga_id=? AND r.os_id=? AND r.estado='PENDENTE'
    AND p.execucao_id=? AND p.comando_id=? AND p.estado='PENDENTE' AND b.saga_id=r.saga_id
    AND b.tipo='SolicitarPausa' AND b.payload->>'executionOperationId'=? AND b.correlation_id=?
   RETURNING p.preparacao_id
   """)){q.setString(1,"ExecucaoPausada".equals(tipo)?"PAUSADA":"RECUSADA");q.setObject(2,mensagem);q.setObject(3,saga);q.setObject(4,os);q.setObject(5,execucao);q.setObject(6,causa);q.setString(7,execucao.toString());q.setString(8,n.path("correlationId").asText());try(var r=q.executeQuery()){if(!r.next())return false;UUID preparacao=r.getObject(1,UUID.class);
    try(var p=c.prepareStatement("UPDATE os_inbox_pausas SET resultado='APLICADA' WHERE mensagem_id=?")){p.setObject(1,mensagem);p.executeUpdate();}
    try(var p=c.prepareStatement("UPDATE os_preparacoes_recuperacao_v2 SET estado=CASE WHEN EXISTS(SELECT 1 FROM os_preparacao_pausas_v2 WHERE preparacao_id=? AND estado='RECUSADA') THEN 'DIVERGENTE' ELSE 'INTERROMPENDO' END WHERE operacao_id=? AND NOT EXISTS(SELECT 1 FROM os_preparacao_pausas_v2 WHERE preparacao_id=? AND estado='PENDENTE') RETURNING estado")){p.setObject(1,preparacao);p.setObject(2,preparacao);p.setObject(3,preparacao);try(var resultado=p.executeQuery()){if(resultado.next()){if("DIVERGENTE".equals(resultado.getString(1)))compensar(c,preparacao,saga);else interromper(c,preparacao,saga);}}}return true;
   }}
 }

 private static void interromper(Connection c,UUID preparacao,UUID saga)throws SQLException {
  try(var q=c.prepareStatement("SELECT execucao_id FROM os_preparacao_pausas_v2 WHERE preparacao_id=? AND estado='PAUSADA' ORDER BY execucao_id FOR UPDATE")){
   q.setObject(1,preparacao);try(var r=q.executeQuery()){while(r.next()){
    UUID execucao=r.getObject(1,UUID.class),comando=UUID.randomUUID();
    try(var p=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarInterrupcao',jsonb_build_object('executionOperationId',?::text),'dgcar.comandos.v1','execution.interrupcao.solicitar.v1',?,?,1)")){p.setObject(1,comando);p.setObject(2,saga);p.setString(3,execucao.toString());p.setString(4,preparacao.toString());p.setObject(5,preparacao);p.executeUpdate();}
    try(var p=c.prepareStatement("UPDATE os_preparacao_pausas_v2 SET estado='INTERRUPCAO_PENDENTE',interrupcao_comando_id=? WHERE preparacao_id=? AND execucao_id=? AND estado='PAUSADA'")){p.setObject(1,comando);p.setObject(2,preparacao);p.setObject(3,execucao);if(p.executeUpdate()!=1)throw new SQLException("Pausa alterada durante interrupção");}
   }}
  }
 }

 static boolean receberInterrupcao(Connection c,JsonNode n,UUID mensagem,UUID saga,UUID os,UUID causa,UUID execucao)throws SQLException {
  try(var q=c.prepareStatement("SELECT 1 FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=? AND o.id=? FOR UPDATE OF s,o")){q.setObject(1,saga);q.setObject(2,os);try(var r=q.executeQuery()){if(!r.next())return false;}}
  UUID preparacao;
  try(var q=c.prepareStatement("""
   UPDATE os_preparacao_pausas_v2 p SET estado=?,interrupcao_evento_id=? FROM os_preparacoes_recuperacao_v2 r,os_outbox b
   WHERE p.preparacao_id=r.operacao_id AND p.interrupcao_comando_id=b.id AND r.saga_id=? AND r.os_id=? AND r.estado IN ('INTERROMPENDO','DIVERGENTE')
    AND p.execucao_id=? AND p.interrupcao_comando_id=? AND p.estado='INTERRUPCAO_PENDENTE' AND b.saga_id=r.saga_id
    AND b.tipo='SolicitarInterrupcao' AND b.payload->>'executionOperationId'=? AND b.correlation_id=? RETURNING r.operacao_id
   """)){q.setString(1,"ExecucaoInterrompida".equals(n.path("type").asText())?"INTERROMPIDA":"INTERRUPCAO_RECUSADA");q.setObject(2,mensagem);q.setObject(3,saga);q.setObject(4,os);q.setObject(5,execucao);q.setObject(6,causa);q.setString(7,execucao.toString());q.setString(8,n.path("correlationId").asText());try(var r=q.executeQuery()){if(!r.next())return false;preparacao=r.getObject(1,UUID.class);}}
  try(var q=c.prepareStatement("UPDATE os_inbox_interrupcao_cancelamento SET resultado='APLICADA' WHERE mensagem_id=?")){q.setObject(1,mensagem);q.executeUpdate();}
  try(var q=c.prepareStatement("UPDATE os_preparacoes_recuperacao_v2 SET estado=CASE WHEN EXISTS(SELECT 1 FROM os_preparacao_pausas_v2 WHERE preparacao_id=? AND estado='INTERRUPCAO_RECUSADA') THEN 'DIVERGENTE' ELSE 'INTERROMPIDA' END WHERE operacao_id=? AND NOT EXISTS(SELECT 1 FROM os_preparacao_pausas_v2 WHERE preparacao_id=? AND estado='INTERRUPCAO_PENDENTE')")){q.setObject(1,preparacao);q.setObject(2,preparacao);q.setObject(3,preparacao);q.executeUpdate();}
  finalizar(c,preparacao);
  return true;
 }

 static void finalizar(Connection c,UUID operacao)throws SQLException {
  UUID saga,os,complemento,conclusao,responsavel,atual;String motivo;long versao;
  try(var q=c.prepareStatement("SELECT r.saga_id,r.os_id,r.complemento_id,r.conclusao_id,r.responsavel_id,r.motivo,s.solicitacao_execucao,s.versao FROM os_preparacoes_recuperacao_v2 r JOIN os_sagas s ON s.id=r.saga_id WHERE r.operacao_id=? AND r.estado='INTERROMPIDA' FOR UPDATE OF r,s")){
   q.setObject(1,operacao);try(var r=q.executeQuery()){if(!r.next())return;saga=r.getObject(1,UUID.class);os=r.getObject(2,UUID.class);complemento=r.getObject(3,UUID.class);conclusao=r.getObject(4,UUID.class);responsavel=r.getObject(5,UUID.class);motivo=r.getString(6);atual=r.getObject(7,UUID.class);versao=r.getLong(8);}
  }
  JsonNode evento;java.util.List<br.com.dgcar.os.domain.DistribuicaoPecas.Conciliacao> plano;
  try{
   new PreparacaoRecuperacaoV2Repository().iniciar(c,saga,os,complemento,atual,conclusao,operacao,responsavel,motivo);
   evento=validarPlano(c,conclusao);plano=FechamentoMultiplasRepository.calcularPlano(c,evento);
  }catch(IllegalArgumentException|IllegalStateException ex){
   try(var q=c.prepareStatement("UPDATE os_preparacoes_recuperacao_v2 SET estado='DIVERGENTE' WHERE operacao_id=?")){q.setObject(1,operacao);q.executeUpdate();}return;
  }
  try(var q=c.prepareStatement("INSERT INTO os_recuperacoes_conclusao_pausa(operacao_id,saga_id,os_id,complemento_id,conclusao_id,responsavel_id,motivo) VALUES (?,?,?,?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,saga);q.setObject(3,os);q.setObject(4,complemento);q.setObject(5,conclusao);q.setObject(6,responsavel);q.setString(7,motivo);q.executeUpdate();}
  FechamentoMultiplasRepository.iniciarConclusaoValidada(c,evento,versao,plano);
  try(var q=c.prepareStatement("UPDATE os_preparacoes_recuperacao_v2 SET estado='APLICADA' WHERE operacao_id=?")){q.setObject(1,operacao);q.executeUpdate();}
 }

 private static void compensar(Connection c,UUID preparacao,UUID saga)throws SQLException {
  try(var q=c.prepareStatement("SELECT execucao_id,comando_id FROM os_preparacao_pausas_v2 WHERE preparacao_id=? AND estado='PAUSADA' ORDER BY execucao_id FOR UPDATE")){
   q.setObject(1,preparacao);try(var r=q.executeQuery()){while(r.next()){
    UUID execucao=r.getObject(1,UUID.class),pausa=r.getObject(2,UUID.class),comando=UUID.randomUUID();
    try(var p=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarRetomada',jsonb_build_object('executionOperationId',?::text,'pauseCommandId',?::text),'dgcar.comandos.v1','execution.pausa.retomar.v1',?,?,1)")){p.setObject(1,comando);p.setObject(2,saga);p.setString(3,execucao.toString());p.setString(4,pausa.toString());p.setString(5,preparacao.toString());p.setObject(6,preparacao);p.executeUpdate();}
    try(var p=c.prepareStatement("UPDATE os_preparacao_pausas_v2 SET estado='RETOMADA_PENDENTE',retomada_comando_id=? WHERE preparacao_id=? AND execucao_id=? AND estado='PAUSADA'")){p.setObject(1,comando);p.setObject(2,preparacao);p.setObject(3,execucao);if(p.executeUpdate()!=1)throw new SQLException("Pausa alterada durante compensação");}
   }}
  }
 }

 static boolean receberRetomada(Connection c,JsonNode n,UUID mensagem,UUID saga,UUID os,UUID causa,UUID execucao)throws SQLException {
  try(var q=c.prepareStatement("""
   UPDATE os_preparacao_pausas_v2 p SET estado=?,retomada_evento_id=?
   FROM os_preparacoes_recuperacao_v2 r,os_outbox b
   WHERE p.preparacao_id=r.operacao_id AND p.retomada_comando_id=b.id AND r.saga_id=? AND r.os_id=? AND r.estado='DIVERGENTE'
    AND p.execucao_id=? AND p.retomada_comando_id=? AND p.estado='RETOMADA_PENDENTE' AND b.saga_id=r.saga_id
    AND b.tipo='SolicitarRetomada' AND b.payload->>'executionOperationId'=? AND b.payload->>'pauseCommandId'=? AND b.correlation_id=?
   """)){
   q.setString(1,"ExecucaoRetomada".equals(n.path("type").asText())?"RETOMADA":"RETOMADA_RECUSADA");q.setObject(2,mensagem);q.setObject(3,saga);q.setObject(4,os);q.setObject(5,execucao);q.setObject(6,causa);q.setString(7,execucao.toString());q.setString(8,n.path("payload").path("pauseCommandId").asText());q.setString(9,n.path("correlationId").asText());
   if(q.executeUpdate()!=1)return false;
   try(var p=c.prepareStatement("UPDATE os_inbox_pausas SET resultado='APLICADA' WHERE mensagem_id=?")){p.setObject(1,mensagem);p.executeUpdate();}return true;
  }
 }
}
