package br.com.dgcar.os.adapter;

import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Cancela casos sem execução nem reservas anteriores, após decisão operacional. */
public final class CancelamentoOsRepository {
 private final DataSource db;
 public CancelamentoOsRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public boolean cancelar(UUID os,UUID operacao,UUID responsavel,String motivo)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);
  if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID saga;long versao;String status,etapa;boolean complemento;
   try(var q=c.prepareStatement("SELECT s.id,s.versao,o.status,s.etapa,s.complemento FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id=? FOR UPDATE OF o,s")){
    q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("OS não encontrada");saga=r.getObject(1,UUID.class);versao=r.getLong(2);status=r.getString(3);etapa=r.getString(4);complemento=r.getBoolean(5);}
   }
   try(var q=c.prepareStatement("SELECT os_id,responsavel_id,motivo FROM os_cancelamentos WHERE operacao_id=?")){
    q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!os.equals(r.getObject(1,UUID.class))||!responsavel.equals(r.getObject(2,UUID.class))||!motivo.equals(r.getString(3)))throw new IllegalStateException("Operação de cancelamento conflitante");c.commit();return false;}}
   }
   if("AGUARDANDO_PECAS".equals(status)&&"PECAS".equals(etapa)&&complemento){
    try(var q=c.prepareStatement("""
     SELECT s.tentativa_reserva IS NOT NULL
       AND EXISTS(SELECT 1 FROM os_inbox_catalog i WHERE i.saga_id=s.id AND i.os_id=s.ordem_id AND i.tipo='EstoqueInsuficiente' AND i.resultado='APLICADA' AND i.conteudo->'payload'->>'operationId'=s.tentativa_reserva::text)
       AND EXISTS(SELECT 1 FROM os_reservas_confirmadas WHERE saga_id=s.id)
       AND EXISTS(SELECT 1 FROM os_outbox WHERE saga_id=s.id AND tipo='SolicitarExecucao')
       AND NOT EXISTS(SELECT 1 FROM os_outbox WHERE saga_id=s.id AND tipo='SolicitarPagamento')
       AND NOT EXISTS(SELECT 1 FROM os_outbox b WHERE b.saga_id=s.id AND b.tipo='SolicitarReservaPecas' AND NOT EXISTS
        (SELECT 1 FROM os_inbox_catalog i WHERE i.saga_id=s.id AND i.os_id=s.ordem_id AND i.resultado='APLICADA' AND i.tipo IN ('EstoqueInsuficiente','PecasReservadas') AND i.conteudo->'payload'->>'operationId'=b.payload->>'operationId'))
       AND NOT EXISTS(SELECT 1 FROM os_inbox_catalog i WHERE i.saga_id=s.id AND i.tipo IN ('EstoqueInsuficiente','PecasReservadas') AND i.resultado<>'APLICADA')
     FROM os_sagas s WHERE s.id=?
     """)){q.setObject(1,saga);try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalStateException("Reserva ou execução exige reconciliação antes da interrupção");}}
    try(var q=c.prepareStatement("INSERT INTO os_cancelamentos(operacao_id,os_id,saga_id,responsavel_id,motivo,estado,cancelado_em) VALUES (?,?,?,?,?,'INTERROMPENDO',NULL)")){q.setObject(1,operacao);q.setObject(2,os);q.setObject(3,saga);q.setObject(4,responsavel);q.setString(5,motivo);q.executeUpdate();}
    try(var q=c.prepareStatement("SELECT payload->>'operationId' FROM os_outbox WHERE saga_id=? AND tipo='SolicitarExecucao'")){
     q.setObject(1,saga);try(var r=q.executeQuery()){while(r.next()){
      UUID execucao=UUID.fromString(r.getString(1)),comando=UUID.randomUUID();
      try(var p=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarInterrupcao',jsonb_build_object('executionOperationId',?::text),'dgcar.comandos.v1','execution.interrupcao.solicitar.v1',?,?,1)")){p.setObject(1,comando);p.setObject(2,saga);p.setString(3,execucao.toString());p.setString(4,operacao.toString());p.setObject(5,operacao);p.executeUpdate();}
      try(var p=c.prepareStatement("INSERT INTO os_cancelamento_interrupcoes(cancelamento_id,execucao_id,comando_id,estado) VALUES (?,?,?,'PENDENTE')")){p.setObject(1,operacao);p.setObject(2,execucao);p.setObject(3,comando);p.executeUpdate();}
     }}
    }
    FechamentoRepository.transicao(c,saga,os,versao,"INTERRUPCAO_CANCELAMENTO","AGUARDANDO_PECAS","INTERRUPCOES_SOLICITADAS");c.commit();return true;
   }
   boolean faltaPecas="AGUARDANDO_PECAS".equals(status)&&"PECAS".equals(etapa)&&!complemento;
   if(faltaPecas){
    try(var q=c.prepareStatement("""
     SELECT s.tentativa_reserva IS NOT NULL AND s.solicitacao_execucao IS NULL
       AND EXISTS(SELECT 1 FROM os_inbox_catalog i WHERE i.saga_id=s.id AND i.os_id=s.ordem_id AND i.tipo='EstoqueInsuficiente' AND i.resultado='APLICADA' AND i.conteudo->'payload'->>'operationId'=s.tentativa_reserva::text)
       AND NOT EXISTS(SELECT 1 FROM os_reservas_confirmadas WHERE saga_id=s.id)
       AND NOT EXISTS(SELECT 1 FROM os_inbox_catalog i WHERE i.saga_id=s.id AND i.tipo='PecasReservadas')
       AND NOT EXISTS(SELECT 1 FROM os_outbox b WHERE b.saga_id=s.id AND b.tipo IN ('SolicitarExecucao','SolicitarPagamento'))
       AND NOT EXISTS(SELECT 1 FROM os_outbox b WHERE b.saga_id=s.id AND b.tipo='SolicitarReservaPecas' AND NOT EXISTS
         (SELECT 1 FROM os_inbox_catalog i WHERE i.saga_id=s.id AND i.os_id=s.ordem_id AND i.tipo='EstoqueInsuficiente' AND i.resultado='APLICADA' AND i.conteudo->'payload'->>'operationId'=b.payload->>'operationId'))
     FROM os_sagas s WHERE s.id=?
     """)){
     q.setObject(1,saga);try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalStateException("Reserva ou execução exige reconciliação antes do cancelamento");}
    }
   }else{
    if(!"AGUARDANDO_APROVACAO".equals(status)||!"DECISAO_OPERACIONAL".equals(etapa)||complemento)throw new IllegalStateException("OS não permite cancelamento sem compensação");
    try(var q=c.prepareStatement("""
    SELECT EXISTS(SELECT 1 FROM os_inbox_aprovacoes i JOIN os_sagas s ON s.id=i.saga_id
      WHERE i.saga_id=? AND i.os_id=? AND i.conteudo->>'tipo'='OrcamentoRecusado'
      AND i.conteudo->>'orcamentoId'=s.orcamento_esperado_id::text AND i.conteudo->>'orcamentoVersao'=s.orcamento_esperado_versao::text)
      AND NOT EXISTS(SELECT 1 FROM os_orcamentos_aprovados WHERE saga_id=?)
      AND NOT EXISTS(SELECT 1 FROM os_reservas_confirmadas WHERE saga_id=?)
      AND NOT EXISTS(SELECT 1 FROM os_outbox WHERE saga_id=? AND tipo IN ('SolicitarExecucao','SolicitarReservaPecas','SolicitarPagamento'))
    """)){
    q.setObject(1,saga);q.setObject(2,os);q.setObject(3,saga);q.setObject(4,saga);q.setObject(5,saga);try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalStateException("Cancelamento exige recusa inicial sem execução ou reservas");}
    }
   }
   try(var q=c.prepareStatement("INSERT INTO os_cancelamentos(operacao_id,os_id,saga_id,responsavel_id,motivo) VALUES (?,?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,os);q.setObject(3,saga);q.setObject(4,responsavel);q.setString(5,motivo);q.executeUpdate();}
   FechamentoRepository.transicao(c,saga,os,versao,"CANCELADA","CANCELADA","OS_CANCELADA");
   try(var q=c.prepareStatement("""
    INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
    SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',o.cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: CANCELADA','corpo',replace(?::text,o.id::text,o.numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2
    FROM os_ordens o WHERE o.id=? AND o.cliente_id IS NOT NULL
    """)){
    q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setString(4,"A ordem de serviço " + os + " foi cancelada.");q.setString(5,operacao.toString());q.setObject(6,operacao);q.setObject(7,os);
    if(q.executeUpdate()!=1)throw new SQLException("OS sem cliente obrigatório; correção dos dados necessária");
   }
   c.commit();return true;
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
 public boolean aguardando(UUID os)throws SQLException{try(var c=db.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_cancelamentos WHERE os_id=? AND estado<>'CONCLUIDA')")){q.setObject(1,os);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
 public boolean registrarEvidencia(UUID os,UUID operacao,UUID responsavel,String motivo,java.util.List<br.com.dgcar.os.domain.DistribuicaoPecas.Uso> usos)throws SQLException{return new EvidenciaCancelamentoRepository(db).registrar(os,operacao,responsavel,motivo,usos);}
 public boolean iniciarConciliacao(UUID os,UUID operacao,UUID responsavel,String motivo)throws SQLException{return new ConciliacaoRevisaoCancelamentoRepository(db).iniciar(os,operacao,responsavel,motivo);}
 public boolean decidirFinanceiro(UUID os,UUID operacao,UUID responsavel,String decisao,String motivo,java.math.BigDecimal valor)throws SQLException{return new DecisaoFinanceiraCancelamentoRepository(db).registrar(os,operacao,responsavel,decisao,motivo,valor);}
 public boolean recuperarCobranca(UUID os,UUID operacao,UUID responsavel,String motivo,com.fasterxml.jackson.databind.JsonNode billing)throws SQLException{return new RecuperacaoCobrancaCancelamentoRepository(db).recuperar(os,operacao,responsavel,motivo,billing);}
 public boolean recuperarEstoque(UUID os,UUID reserva,UUID operacao,UUID responsavel,String motivo,com.fasterxml.jackson.databind.JsonNode catalog)throws SQLException{return new ConciliacaoRevisaoCancelamentoRepository(db).recuperar(os,reserva,operacao,responsavel,motivo,catalog);}
 public boolean retentarEstoque(UUID os,UUID reserva,UUID operacao,UUID responsavel,String motivo,com.fasterxml.jackson.databind.JsonNode catalog)throws SQLException{return new ConciliacaoRevisaoCancelamentoRepository(db).retentar(os,reserva,operacao,responsavel,motivo,catalog);}
 public boolean solicitarDiagnosticoComplementar(UUID os,UUID operacao,UUID responsavel,String motivo)throws SQLException{return new DiagnosticoComplementarRepository(db).solicitar(os,operacao,responsavel,motivo);}
 public String consultarPausasComplemento(UUID os)throws SQLException{return new PausaComplementoRepository(db).consultar(os);}
 public boolean recuperarConclusaoPausa(UUID os,UUID operacao,UUID responsavel,UUID conclusao,String motivo)throws SQLException{return new RecuperacaoConclusaoPausaRepository(db).recuperar(os,operacao,responsavel,conclusao,motivo);}
 public boolean revisarRejeicaoEstoque(UUID os,UUID reserva,UUID operacao,UUID responsavel,String decisao,String motivo,com.fasterxml.jackson.databind.JsonNode catalog)throws SQLException{return new ConciliacaoRevisaoCancelamentoRepository(db).revisarRejeicao(os,reserva,operacao,responsavel,decisao,motivo,catalog);}
 public String consultar(UUID os)throws SQLException{
  try(var c=db.getConnection();var q=c.prepareStatement("""
   SELECT jsonb_build_object('cancelamentoId',x.operacao_id,'osId',x.os_id,'sagaId',x.saga_id,'estado',x.estado,'solicitadoEm',x.solicitado_em,'canceladoEm',x.cancelado_em,
    'interrupcoes',COALESCE((SELECT jsonb_agg(jsonb_build_object('execucaoId',i.execucao_id,'estado',i.estado,'eventoId',i.evento_id) ORDER BY i.execucao_id) FROM os_cancelamento_interrupcoes i WHERE i.cancelamento_id=x.operacao_id),'[]'::jsonb),
    'reservas',COALESCE((SELECT jsonb_agg(jsonb_build_object('reservaId',r.reserva_id,'estado',r.estado,'eventoId',r.evento_id) ORDER BY r.reserva_id) FROM os_cancelamento_reservas r WHERE r.cancelamento_id=x.operacao_id),'[]'::jsonb),
    'evidenciaConsumo',(SELECT jsonb_build_object('operacaoId',e.operacao_id,'responsavelId',e.responsavel_id,'motivo',e.motivo,'reservas',e.usos,'registradoEm',e.registrado_em) FROM os_cancelamento_evidencias e WHERE e.cancelamento_id=x.operacao_id),
    'conciliacao',(SELECT jsonb_build_object('operacaoId',c.operacao_id,'responsavelId',c.responsavel_id,'motivo',c.motivo,'registradoEm',c.registrado_em,'reservas',COALESCE((SELECT jsonb_agg(jsonb_build_object('reservaId',r.reserva_id,'estado',r.estado,'itens',r.itens) ORDER BY r.reserva_id) FROM os_revisao_reservas r WHERE r.cancelamento_id=c.cancelamento_id),'[]'::jsonb)) FROM os_revisao_conciliacoes c WHERE c.cancelamento_id=x.operacao_id),
    'decisoesFinanceiras',COALESCE((SELECT jsonb_agg(jsonb_build_object('operacaoId',d.operacao_id,'responsavelId',d.responsavel_id,'decisao',d.decisao,'motivo',d.motivo,'valor',d.valor,'registradoEm',d.registrado_em) ORDER BY d.registrado_em,d.operacao_id) FROM os_cancelamento_decisoes_financeiras d WHERE d.cancelamento_id=x.operacao_id),'[]'::jsonb),
    'eventosCobranca',COALESCE((SELECT jsonb_agg(jsonb_build_object('mensagemId',i.mensagem_id,'resultado',i.resultado,'registradoEm',i.registrado_em,'evento',i.conteudo) ORDER BY i.registrado_em,i.mensagem_id) FROM os_inbox_resultado_cobranca i WHERE i.conteudo->>'sagaId'=x.saga_id::text AND i.conteudo->>'osId'=x.os_id::text),'[]'::jsonb),
    'recuperacoesCobranca',COALESCE((SELECT jsonb_agg(jsonb_build_object('operacaoId',r.operacao_id,'responsavelId',r.responsavel_id,'motivo',r.motivo,'eventoId',r.evento_id,'registradoEm',r.registrado_em) ORDER BY r.registrado_em,r.operacao_id) FROM os_recuperacoes_cobranca_cancelamento r WHERE r.cancelamento_id=x.operacao_id),'[]'::jsonb),
    'recuperacoesEstoque',COALESCE((SELECT jsonb_agg(jsonb_build_object('operacaoId',r.operacao_id,'reservaId',r.reserva_id,'responsavelId',r.responsavel_id,'motivo',r.motivo,'eventoId',r.evento_id,'registradoEm',r.registrado_em) ORDER BY r.registrado_em,r.operacao_id) FROM os_recuperacoes_revisao_estoque r WHERE r.cancelamento_id=x.operacao_id),'[]'::jsonb),
    'retentativasEstoque',COALESCE((SELECT jsonb_agg(jsonb_build_object('operacaoId',r.operacao_id,'reservaId',r.reserva_id,'responsavelId',r.responsavel_id,'motivo',r.motivo,'comandoId',r.comando_id,'revisaoId',r.revisao_id,'registradoEm',r.registrado_em) ORDER BY r.registrado_em,r.operacao_id) FROM os_retentativas_revisao_estoque r WHERE r.cancelamento_id=x.operacao_id),'[]'::jsonb),
    'revisoesRejeicaoEstoque',COALESCE((SELECT jsonb_agg(jsonb_build_object('operacaoId',r.operacao_id,'reservaId',r.reserva_id,'comandoId',r.comando_id,'responsavelId',r.responsavel_id,'decisao',r.decisao,'motivo',r.motivo,'evidencias',r.evidencias,'catalog',r.fotografia_catalog,'comando',r.comando,'registradoEm',r.registrado_em) ORDER BY r.sequencia) FROM os_revisoes_rejeicao_estoque r WHERE r.cancelamento_id=x.operacao_id),'[]'::jsonb))::text
   FROM os_cancelamentos x WHERE x.os_id=?
   """)){q.setObject(1,os);try(var r=q.executeQuery()){return r.next()?r.getString(1):null;}}
 }
}
