package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.JsonNode;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Guarda solicitações e confirmações de pausa individualmente na transação do OS. */
public final class PausaComplementoRepository {
 private final DataSource db;
 public PausaComplementoRepository(DataSource db){this.db=Objects.requireNonNull(db);}

 /** Apresenta o estado atual e os eventos preservados para análise operacional. */
 public String consultar(UUID os)throws SQLException {
  Objects.requireNonNull(os);
  try(var c=db.getConnection();var q=c.prepareStatement("""
   SELECT jsonb_build_object('osId',d.os_id,'sagaId',d.saga_id,'complementoId',d.operacao_id,
    'etapa',s.etapa,'status',o.status,'responsavelId',d.responsavel_id,'motivo',d.motivo,
    'diagnosticoLiberado',b.liberado,'solicitadoEm',d.registrado_em,
    'execucoes',COALESCE((SELECT jsonb_agg(jsonb_build_object('execucaoId',p.execucao_id,'estado',p.estado,
      'comandoPausaId',p.comando_id,'eventoPausa',i.conteudo,'comandoRetomadaId',p.retomada_comando_id,'eventoRetomada',t.conteudo) ORDER BY p.execucao_id)
      FROM os_complemento_pausas p LEFT JOIN os_inbox_pausas i ON i.mensagem_id=p.evento_id LEFT JOIN os_inbox_pausas t ON t.mensagem_id=p.retomada_evento_id
      WHERE p.complemento_id=d.operacao_id),'[]'::jsonb),
    'conclusoes',COALESCE((SELECT jsonb_agg(jsonb_build_object('mensagemId',i.mensagem_id,'resultado',i.resultado,'evento',i.conteudo) ORDER BY i.mensagem_id)
      FROM os_inbox_fechamento i WHERE i.conteudo->>'sagaId'=s.id::text AND i.conteudo->>'osId'=o.id::text AND i.conteudo->>'type'='ExecucaoConcluida'),'[]'::jsonb),
    'eventosPausaParaReconciliar',COALESCE((SELECT jsonb_agg(jsonb_build_object('mensagemId',i.mensagem_id,'evento',i.conteudo) ORDER BY i.mensagem_id)
      FROM os_inbox_pausas i WHERE i.resultado='RECONCILIAR' AND i.conteudo->>'sagaId'=s.id::text AND i.conteudo->>'osId'=o.id::text),'[]'::jsonb),
    'recuperacoesConclusao',COALESCE((SELECT jsonb_agg(jsonb_build_object('operacaoId',r.operacao_id,'conclusaoId',r.conclusao_id,'responsavelId',r.responsavel_id,'motivo',r.motivo,'registradoEm',r.registrado_em) ORDER BY r.registrado_em)
      FROM os_recuperacoes_conclusao_pausa r WHERE r.complemento_id=d.operacao_id),'[]'::jsonb),
    'preparacoesV2',COALESCE((SELECT jsonb_agg(jsonb_build_object('operacaoId',r.operacao_id,'conclusaoId',r.conclusao_id,'responsavelId',r.responsavel_id,'motivo',r.motivo,'estado',r.estado,'registradoEm',r.registrado_em,
      'execucoes',COALESCE((SELECT jsonb_agg(jsonb_build_object('execucaoId',p.execucao_id,'estado',p.estado,'comandoPausaId',p.comando_id,'eventoPausa',i.conteudo,'comandoRetomadaId',p.retomada_comando_id,'eventoRetomada',t.conteudo,'comandoInterrupcaoId',p.interrupcao_comando_id,'eventoInterrupcao',v.conteudo) ORDER BY p.execucao_id)
       FROM os_preparacao_pausas_v2 p LEFT JOIN os_inbox_pausas i ON i.mensagem_id=p.evento_id LEFT JOIN os_inbox_pausas t ON t.mensagem_id=p.retomada_evento_id LEFT JOIN os_inbox_interrupcao_cancelamento v ON v.mensagem_id=p.interrupcao_evento_id WHERE p.preparacao_id=r.operacao_id),'[]'::jsonb)) ORDER BY r.registrado_em)
      FROM os_preparacoes_recuperacao_v2 r WHERE r.complemento_id=d.operacao_id),'[]'::jsonb))::text
   FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id
   JOIN os_diagnosticos_complementares d ON d.saga_id=s.id AND d.comando_id=s.solicitacao_diagnostico_id
   JOIN os_outbox b ON b.id=d.comando_id WHERE o.id=?
   """)){q.setObject(1,os);try(var r=q.executeQuery()){return r.next()?r.getString(1):null;}}
 }

 /** Deve ser chamado na transação que bloqueou a OS, a Saga e registrou o complemento. */
 public void iniciar(Connection c,UUID saga,UUID complemento)throws SQLException {
  Objects.requireNonNull(c);Objects.requireNonNull(saga);Objects.requireNonNull(complemento);
  if(c.getAutoCommit())throw new IllegalArgumentException("A coordenação exige uma transação local");
  try(var q=c.prepareStatement("SELECT 1 FROM os_diagnosticos_complementares WHERE operacao_id=? AND saga_id=?")){q.setObject(1,complemento);q.setObject(2,saga);try(var r=q.executeQuery()){if(!r.next())throw new IllegalArgumentException("Complemento não pertence à Saga");}}
  try(var q=c.prepareStatement("""
   SELECT count(*),count(*) FILTER (WHERE EXISTS
    (SELECT 1 FROM os_inbox_aceite_execucao i WHERE i.resultado='APLICADA' AND i.conteudo->>'causationId'=b.id::text))
   FROM os_outbox b WHERE b.saga_id=? AND b.tipo='SolicitarExecucao'
   """)) {q.setObject(1,saga);try(var r=q.executeQuery()){r.next();if(r.getLong(1)==0||r.getLong(1)!=r.getLong(2))throw new IllegalStateException("Todas as execuções devem ter aceite aplicado antes da pausa");}}
  try(var q=c.prepareStatement("SELECT payload->>'operationId' FROM os_outbox WHERE saga_id=? AND tipo='SolicitarExecucao' ORDER BY id")) {
   q.setObject(1,saga);try(var r=q.executeQuery()){while(r.next()) {
    UUID execucao=UUID.fromString(r.getString(1)),comando=UUID.randomUUID();
    try(var p=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarPausa',jsonb_build_object('executionOperationId',?::text),'dgcar.comandos.v1','execution.pausa.solicitar.v1',?,?,1)")) {p.setObject(1,comando);p.setObject(2,saga);p.setString(3,execucao.toString());p.setString(4,complemento.toString());p.setObject(5,complemento);p.executeUpdate();}
    try(var p=c.prepareStatement("INSERT INTO os_complemento_pausas(complemento_id,execucao_id,comando_id,estado) VALUES (?,?,?,'PENDENTE')")) {p.setObject(1,complemento);p.setObject(2,execucao);p.setObject(3,comando);p.executeUpdate();}
   }}
  }
 }
 /** Solicita a retomada somente depois de conhecer o resultado de todas as pausas. */
 public void iniciarRetomadas(Connection c,UUID saga,UUID complemento)throws SQLException {
  Objects.requireNonNull(c);Objects.requireNonNull(saga);Objects.requireNonNull(complemento);
  if(c.getAutoCommit())throw new IllegalArgumentException("A coordenação exige uma transação local");
  try(var q=c.prepareStatement("SELECT 1 FROM os_diagnosticos_complementares WHERE operacao_id=? AND saga_id=?")){q.setObject(1,complemento);q.setObject(2,saga);try(var r=q.executeQuery()){if(!r.next())throw new IllegalArgumentException("Complemento não pertence à Saga");}}
  try(var q=c.prepareStatement("SELECT count(*),count(*) FILTER (WHERE estado='PENDENTE') FROM os_complemento_pausas WHERE complemento_id=?")){q.setObject(1,complemento);try(var r=q.executeQuery()){r.next();if(r.getLong(1)==0||r.getLong(2)>0)throw new IllegalStateException("Aguardar todas as respostas de pausa");}}
  try(var q=c.prepareStatement("SELECT execucao_id,comando_id FROM os_complemento_pausas WHERE complemento_id=? AND estado='PAUSADA' ORDER BY execucao_id FOR UPDATE")) {
   q.setObject(1,complemento);try(var r=q.executeQuery()){while(r.next()) {
    UUID execucao=r.getObject(1,UUID.class),pausa=r.getObject(2,UUID.class),comando=UUID.randomUUID();
    try(var p=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarRetomada',jsonb_build_object('executionOperationId',?::text,'pauseCommandId',?::text),'dgcar.comandos.v1','execution.pausa.retomar.v1',?,?,1)")){p.setObject(1,comando);p.setObject(2,saga);p.setString(3,execucao.toString());p.setString(4,pausa.toString());p.setString(5,complemento.toString());p.setObject(6,complemento);p.executeUpdate();}
    try(var p=c.prepareStatement("UPDATE os_complemento_pausas SET estado='RETOMADA_PENDENTE',retomada_comando_id=? WHERE complemento_id=? AND execucao_id=? AND estado='PAUSADA'")){p.setObject(1,comando);p.setObject(2,complemento);p.setObject(3,execucao);if(p.executeUpdate()!=1)throw new SQLException("Pausa alterada durante a retomada");}
   }}
  }
 }
 public void receber(JsonNode n)throws SQLException {
  UUID mensagem=id(n,"messageId"),saga=id(n,"sagaId"),os=id(n,"osId"),causa=id(n,"causationId"),execucao=id(n.path("payload"),"executionOperationId");String tipo=n.path("type").asText();
  if(!"ExecucaoPausada".equals(tipo)&&!"PausaRecusada".equals(tipo)&&!"ExecucaoRetomada".equals(tipo)&&!"RetomadaRecusada".equals(tipo))throw new IllegalArgumentException("Evento de pausa inválido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try {
   try(var q=c.prepareStatement("INSERT INTO os_inbox_pausas(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR') ON CONFLICT DO NOTHING")) {
    q.setObject(1,mensagem);q.setString(2,n.toString());if(q.executeUpdate()==0){try(var v=c.prepareStatement("SELECT conteudo=CAST(? AS jsonb) FROM os_inbox_pausas WHERE mensagem_id=?")){v.setString(1,n.toString());v.setObject(2,mensagem);try(var r=v.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalArgumentException("Evento conflitante");}}c.commit();return;}
   }
   try(var q=c.prepareStatement("SELECT 1 FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=? AND o.id=? FOR UPDATE OF s,o")){q.setObject(1,saga);q.setObject(2,os);try(var r=q.executeQuery()){if(!r.next()){c.commit();return;}}}
   if("ExecucaoRetomada".equals(tipo)||"RetomadaRecusada".equals(tipo)) {
    try(var q=c.prepareStatement("""
     UPDATE os_complemento_pausas p SET estado=?,retomada_evento_id=? FROM os_diagnosticos_complementares d,os_outbox b
     WHERE p.complemento_id=d.operacao_id AND b.id=p.retomada_comando_id AND d.saga_id=? AND d.os_id=?
      AND p.execucao_id=? AND p.retomada_comando_id=? AND p.estado='RETOMADA_PENDENTE' AND b.saga_id=d.saga_id
      AND b.tipo='SolicitarRetomada' AND b.payload->>'executionOperationId'=? AND b.payload->>'pauseCommandId'=? AND b.correlation_id=?
     """)) {
     q.setString(1,"ExecucaoRetomada".equals(tipo)?"RETOMADA":"RETOMADA_RECUSADA");q.setObject(2,mensagem);q.setObject(3,saga);q.setObject(4,os);q.setObject(5,execucao);q.setObject(6,causa);q.setString(7,execucao.toString());q.setString(8,n.path("payload").path("pauseCommandId").asText());q.setString(9,n.path("correlationId").asText());
     if(q.executeUpdate()==1){try(var p=c.prepareStatement("UPDATE os_inbox_pausas SET resultado='APLICADA' WHERE mensagem_id=?")){p.setObject(1,mensagem);p.executeUpdate();}avancar(c,saga,os,mensagem);}
     else PreparacaoRecuperacaoV2Repository.receberRetomada(c,n,mensagem,saga,os,causa,execucao);
    }
    c.commit();return;
   }
   try(var q=c.prepareStatement("""
    UPDATE os_complemento_pausas p SET estado=?,evento_id=? FROM os_diagnosticos_complementares d,os_outbox b
    WHERE p.complemento_id=d.operacao_id AND b.id=p.comando_id AND d.saga_id=? AND d.os_id=?
      AND p.execucao_id=? AND p.comando_id=? AND p.estado='PENDENTE' AND b.saga_id=d.saga_id
      AND b.tipo='SolicitarPausa' AND b.payload->>'executionOperationId'=? AND b.correlation_id=?
    """)) {
    q.setString(1,"ExecucaoPausada".equals(tipo)?"PAUSADA":"RECUSADA");q.setObject(2,mensagem);q.setObject(3,saga);q.setObject(4,os);q.setObject(5,execucao);q.setObject(6,causa);q.setString(7,execucao.toString());q.setString(8,n.path("correlationId").asText());
    if(q.executeUpdate()==1){try(var p=c.prepareStatement("UPDATE os_inbox_pausas SET resultado='APLICADA' WHERE mensagem_id=?")){p.setObject(1,mensagem);p.executeUpdate();}avancar(c,saga,os,mensagem);}
    else PreparacaoRecuperacaoV2Repository.receber(c,n,mensagem,saga,os,causa,execucao);
   }
   c.commit();
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
 private void avancar(Connection c,UUID saga,UUID os,UUID evento)throws SQLException {
  UUID complemento;long versao;String etapa;
  try(var q=c.prepareStatement("SELECT d.operacao_id,s.versao,s.etapa FROM os_sagas s JOIN os_diagnosticos_complementares d ON d.saga_id=s.id AND d.comando_id=s.solicitacao_diagnostico_id WHERE s.id=? AND d.os_id=?")){q.setObject(1,saga);q.setObject(2,os);try(var r=q.executeQuery()){if(!r.next())return;complemento=r.getObject(1,UUID.class);versao=r.getLong(2);etapa=r.getString(3);}}
  if("PAUSANDO_COMPLEMENTO".equals(etapa)) {
   long pendentes,recusadas;try(var q=c.prepareStatement("SELECT count(*) FILTER (WHERE estado='PENDENTE'),count(*) FILTER (WHERE estado='RECUSADA') FROM os_complemento_pausas WHERE complemento_id=?")){q.setObject(1,complemento);try(var r=q.executeQuery()){r.next();pendentes=r.getLong(1);recusadas=r.getLong(2);}}
   if(pendentes>0)return;
   if(recusadas>0) {
    iniciarRetomadas(c,saga,complemento);
    FechamentoRepository.transicao(c,saga,os,versao,"REVISAO_PAUSA_COMPLEMENTO","AGUARDANDO_CONCILIACAO","PAUSA_COMPLEMENTO_RECUSADA");
    return;
   }
   try(var q=c.prepareStatement("UPDATE os_outbox SET liberado=true WHERE id=(SELECT comando_id FROM os_diagnosticos_complementares WHERE operacao_id=?) AND publicado_em IS NULL")){q.setObject(1,complemento);if(q.executeUpdate()!=1)throw new SQLException("Comando de diagnóstico não está disponível");}
   FechamentoRepository.transicao(c,saga,os,versao,"DIAGNOSTICO","EM_DIAGNOSTICO","PAUSAS_COMPLEMENTO_CONFIRMADAS");
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: EM_DIAGNOSTICO','corpo',replace(?::text,id::text,numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2 FROM os_ordens WHERE id=?")){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setString(4,"A ordem de serviço "+os+" está com status EM_DIAGNOSTICO.");q.setString(5,complemento.toString());q.setObject(6,evento);q.setObject(7,os);if(q.executeUpdate()!=1)throw new SQLException("OS não encontrada");}
  } else if("RETOMANDO_COMPLEMENTO".equals(etapa)) {
   long pendentes,recusadas;try(var q=c.prepareStatement("SELECT count(*) FILTER (WHERE estado='RETOMADA_PENDENTE'),count(*) FILTER (WHERE estado='RETOMADA_RECUSADA') FROM os_complemento_pausas WHERE complemento_id=?")){q.setObject(1,complemento);try(var r=q.executeQuery()){r.next();pendentes=r.getLong(1);recusadas=r.getLong(2);}}
   if(pendentes>0)return;
   if(recusadas>0)FechamentoRepository.transicao(c,saga,os,versao,"REVISAO_PAUSA_COMPLEMENTO","AGUARDANDO_CONCILIACAO","RETOMADA_COMPLEMENTO_RECUSADA");
   else {
    FechamentoRepository.transicao(c,saga,os,versao,"EXECUCAO","EM_EXECUCAO","RETOMADAS_COMPLEMENTO_CONFIRMADAS");
    try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: EM_EXECUCAO','corpo',replace(?::text,id::text,numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2 FROM os_ordens WHERE id=?")){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setString(4,"A ordem de serviço "+os+" está com status EM_EXECUCAO.");q.setString(5,complemento.toString());q.setObject(6,evento);q.setObject(7,os);if(q.executeUpdate()!=1)throw new SQLException("OS não encontrada");}
   }
  }
 }
 private static UUID id(JsonNode n,String campo){return UUID.fromString(n.path(campo).asText());}
}
