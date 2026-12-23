package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Recupera uma conclusão v1 já recebida para uma única execução e reserva. */
public final class RecuperacaoConclusaoPausaRepository {
 private static final ObjectMapper JSON=new ObjectMapper();
 private final DataSource db;
 public RecuperacaoConclusaoPausaRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public boolean recuperar(UUID os,UUID operacao,UUID responsavel,UUID conclusao,String motivo)throws SQLException {
  Objects.requireNonNull(os);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);Objects.requireNonNull(conclusao);
  if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try {
   UUID saga,complemento,execucao;long versao;String etapa,status;
   try(var q=c.prepareStatement("SELECT s.id,s.versao,s.etapa,o.status,d.operacao_id,s.solicitacao_execucao FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id JOIN os_diagnosticos_complementares d ON d.saga_id=s.id AND d.comando_id=s.solicitacao_diagnostico_id WHERE o.id=? FOR UPDATE OF s,o")){q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Complemento não encontrado");saga=r.getObject(1,UUID.class);versao=r.getLong(2);etapa=r.getString(3);status=r.getString(4);complemento=r.getObject(5,UUID.class);execucao=r.getObject(6,UUID.class);}}
   try(var q=c.prepareStatement("SELECT os_id,responsavel_id,conclusao_id,motivo FROM os_recuperacoes_conclusao_pausa WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!os.equals(r.getObject(1,UUID.class))||!responsavel.equals(r.getObject(2,UUID.class))||!conclusao.equals(r.getObject(3,UUID.class))||!motivo.equals(r.getString(4)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   try(var q=c.prepareStatement("SELECT os_id,responsavel_id,conclusao_id,motivo FROM os_preparacoes_recuperacao_v2 WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!os.equals(r.getObject(1,UUID.class))||!responsavel.equals(r.getObject(2,UUID.class))||!conclusao.equals(r.getObject(3,UUID.class))||!motivo.equals(r.getString(4)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   if(!"REVISAO_PAUSA_COMPLEMENTO".equals(etapa)||!"AGUARDANDO_CONCILIACAO".equals(status)||execucao==null)throw new IllegalStateException("Estado incompatível com a recuperação");
   boolean v2;try(var q=c.prepareStatement("SELECT conteudo->>'version'='2' FROM os_inbox_fechamento WHERE mensagem_id=?")){q.setObject(1,conclusao);try(var r=q.executeQuery()){v2=r.next()&&r.getBoolean(1);}}
   if(v2){try{new PreparacaoRecuperacaoV2Repository().iniciar(c,saga,os,complemento,execucao,conclusao,operacao,responsavel,motivo);}catch(IllegalArgumentException ex){throw new IllegalStateException("Plano de conciliação inválido",ex);}PreparacaoRecuperacaoV2Repository.finalizar(c,operacao);c.commit();return true;}
   String conteudo;
   try(var q=c.prepareStatement("""
    SELECT i.conteudo::text FROM os_inbox_fechamento i
    JOIN os_outbox b ON b.id::text=i.conteudo->>'causationId' AND b.saga_id=? AND b.tipo='SolicitarExecucao'
    JOIN os_complemento_pausas p ON p.complemento_id=? AND p.execucao_id=? AND p.estado='RECUSADA'
    JOIN os_inbox_pausas ip ON ip.mensagem_id=p.evento_id AND ip.resultado='APLICADA'
    WHERE i.mensagem_id=? AND i.resultado='RECONCILIAR' AND i.conteudo->>'type'='ExecucaoConcluida'
     AND i.conteudo->>'version'='1' AND i.conteudo->>'sagaId'=? AND i.conteudo->>'osId'=?
     AND i.conteudo->'payload'->>'operationId'=? AND b.payload->>'operationId'=?
     AND b.correlation_id=i.conteudo->>'correlationId'
     AND b.payload->>'orcamentoId'=i.conteudo->'payload'->>'orcamentoId'
     AND b.payload->>'orcamentoVersao'=i.conteudo->'payload'->>'orcamentoVersao'
     AND b.payload->>'reservaId'=i.conteudo->'payload'->>'reservaId'
     AND ip.conteudo->>'type'='PausaRecusada' AND ip.conteudo->>'sagaId'=? AND ip.conteudo->>'osId'=?
     AND ip.conteudo->>'causationId'=p.comando_id::text AND ip.conteudo->>'correlationId'=p.complemento_id::text
     AND ip.conteudo->'payload'->>'executionOperationId'=p.execucao_id::text AND ip.conteudo->'payload'->>'motivo'='EXECUCAO_CONCLUIDA'
     AND EXISTS(SELECT 1 FROM os_inbox_aceite_execucao a WHERE a.resultado='APLICADA' AND a.conteudo->>'causationId'=b.id::text)
     AND (SELECT count(*) FROM os_complemento_pausas WHERE complemento_id=p.complemento_id)=1
     AND (SELECT count(*) FROM os_orcamentos_aprovados WHERE saga_id=b.saga_id)=1
     AND EXISTS(SELECT 1 FROM os_orcamentos_aprovados a WHERE a.saga_id=b.saga_id AND a.os_id=? AND a.orcamento_id::text=b.payload->>'orcamentoId' AND a.orcamento_versao::text=b.payload->>'orcamentoVersao')
     AND (SELECT count(*) FROM os_reservas_confirmadas WHERE saga_id=b.saga_id)=1
     AND EXISTS(SELECT 1 FROM os_reservas_confirmadas r WHERE r.saga_id=b.saga_id AND r.os_id=? AND r.reserva_id::text=b.payload->>'reservaId' AND r.orcamento_id::text=b.payload->>'orcamentoId' AND r.orcamento_versao::text=b.payload->>'orcamentoVersao')
     AND NOT EXISTS(SELECT 1 FROM os_cancelamentos WHERE saga_id=b.saga_id)
     AND NOT EXISTS(SELECT 1 FROM os_fechamentos WHERE saga_id=b.saga_id)
     AND NOT EXISTS(SELECT 1 FROM os_fechamentos_multiplos WHERE saga_id=b.saga_id)
     AND NOT EXISTS(SELECT 1 FROM os_inbox_fechamento outra WHERE outra.mensagem_id<>i.mensagem_id AND outra.conteudo->>'type'='ExecucaoConcluida' AND outra.conteudo->>'sagaId'=? AND outra.conteudo->>'osId'=?)
    FOR UPDATE OF i
    """)){q.setObject(1,saga);q.setObject(2,complemento);q.setObject(3,execucao);q.setObject(4,conclusao);q.setString(5,saga.toString());q.setString(6,os.toString());q.setString(7,execucao.toString());q.setString(8,execucao.toString());q.setString(9,saga.toString());q.setString(10,os.toString());q.setObject(11,os);q.setObject(12,os);q.setString(13,saga.toString());q.setString(14,os.toString());try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Evidências insuficientes ou conflitantes para recuperação");conteudo=r.getString(1);}}
   com.fasterxml.jackson.databind.JsonNode evento;try{evento=JSON.readTree(conteudo);}catch(java.io.IOException ex){throw new SQLException("Evento inválido",ex);}
   var payload=evento.path("payload");UUID reserva=UUID.fromString(payload.path("reservaId").asText());long orcamento=payload.path("orcamentoId").longValue();int numeroVersao=payload.path("orcamentoVersao").intValue();String correlacao=evento.path("correlationId").asText();
   var pecas=payload.path("pecasUtilizadas");if(!pecas.isArray())throw new IllegalStateException("Itens da conclusão inválidos");
   String destino=pecas.isEmpty()?"LIBERACAO_ESTOQUE":"BAIXA_ESTOQUE";
   try(var q=c.prepareStatement("INSERT INTO os_fechamentos(saga_id,os_id,conclusao_id,reserva_id,orcamento_id,orcamento_versao,correlation_id,etapa) VALUES (?,?,?,?,?,?,?,?)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,conclusao);q.setObject(4,reserva);q.setLong(5,orcamento);q.setInt(6,numeroVersao);q.setString(7,correlacao);q.setString(8,destino);q.executeUpdate();}
   var comandoPayload=JSON.createObjectNode().put("operationId",UUID.randomUUID().toString()).put("reservaId",reserva.toString());if(!pecas.isEmpty())comandoPayload.set("itens",pecas.deepCopy());
   UUID comando=FechamentoRepository.enviar(c,saga,pecas.isEmpty()?"LiberarReserva":"RegistrarUsoPecas",pecas.isEmpty()?"catalog.reserva.liberar.v2":"catalog.reserva.usar.v2",correlacao,conclusao,comandoPayload);
   try(var q=c.prepareStatement("UPDATE os_fechamentos SET comando_ativo=? WHERE saga_id=?")){q.setObject(1,comando);q.setObject(2,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_inbox_fechamento SET resultado='APLICADA' WHERE mensagem_id=? AND resultado='RECONCILIAR'")){q.setObject(1,conclusao);if(q.executeUpdate()!=1)throw new IllegalStateException("Conclusão já tratada");}
   try(var q=c.prepareStatement("INSERT INTO os_recuperacoes_conclusao_pausa(operacao_id,saga_id,os_id,complemento_id,conclusao_id,responsavel_id,motivo) VALUES (?,?,?,?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,saga);q.setObject(3,os);q.setObject(4,complemento);q.setObject(5,conclusao);q.setObject(6,responsavel);q.setString(7,motivo);q.executeUpdate();}
   FechamentoRepository.transicao(c,saga,os,versao,destino,"AGUARDANDO_CONCILIACAO","CONCLUSAO_PAUSA_RECUPERADA");FechamentoRepository.notificarFinalizacao(c,saga,os,conclusao,correlacao);c.commit();return true;
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }
}
