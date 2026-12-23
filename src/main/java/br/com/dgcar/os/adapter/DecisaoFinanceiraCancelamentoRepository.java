package br.com.dgcar.os.adapter;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Registra a decisão operacional e conclui somente a dispensa financeira. */
public final class DecisaoFinanceiraCancelamentoRepository {
 private final DataSource db;
 public DecisaoFinanceiraCancelamentoRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public boolean registrar(UUID os,UUID operacao,UUID responsavel,String decisao,String motivo,BigDecimal valor)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);
  if(!"COBRAR".equals(decisao)&&!"DISPENSAR".equals(decisao)&&!"OUTRO".equals(decisao))throw new IllegalArgumentException("Decisão inválida");
  if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  if("COBRAR".equals(decisao)){if(valor==null||valor.signum()<=0||valor.compareTo(new BigDecimal("999999999999.99"))>0)throw new IllegalArgumentException("Valor inválido");try{valor=valor.setScale(2,RoundingMode.UNNECESSARY);}catch(ArithmeticException e){throw new IllegalArgumentException("Valor inválido",e);}}else if(valor!=null)throw new IllegalArgumentException("Valor não permitido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID cancelamento,saga;long versao;String estado,etapa,status;
   try(var q=c.prepareStatement("SELECT x.operacao_id,x.saga_id,s.versao,x.estado,s.etapa,o.status FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id WHERE x.os_id=? FOR UPDATE OF x,s,o")){q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Cancelamento não encontrado");cancelamento=r.getObject(1,UUID.class);saga=r.getObject(2,UUID.class);versao=r.getLong(3);estado=r.getString(4);etapa=r.getString(5);status=r.getString(6);}}
   try(var q=c.prepareStatement("SELECT cancelamento_id,responsavel_id,decisao,motivo,valor FROM os_cancelamento_decisoes_financeiras WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){var anterior=r.getBigDecimal(5);if(!cancelamento.equals(r.getObject(1,UUID.class))||!responsavel.equals(r.getObject(2,UUID.class))||!decisao.equals(r.getString(3))||!motivo.equals(r.getString(4))||!(valor==null?anterior==null:anterior!=null&&valor.compareTo(anterior)==0))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   if(!("AGUARDANDO_DECISAO_FINANCEIRA".equals(estado)||"REVISAO_FINANCEIRA".equals(estado))||!"DECISAO_FINANCEIRA_CANCELAMENTO".equals(etapa)||!"AGUARDANDO_PECAS".equals(status))throw new IllegalStateException("Decisão não elegível");
   try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_revisao_reservas WHERE cancelamento_id=?) AND NOT EXISTS(SELECT 1 FROM os_revisao_reservas WHERE cancelamento_id=? AND estado<>'LIBERADA')")){q.setObject(1,cancelamento);q.setObject(2,cancelamento);try(var r=q.executeQuery()){r.next();if(!r.getBoolean(1))throw new IllegalStateException("Reservas não conciliadas");}}
   try(var q=c.prepareStatement("INSERT INTO os_cancelamento_decisoes_financeiras(operacao_id,cancelamento_id,responsavel_id,decisao,motivo,valor) VALUES (?,?,?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,cancelamento);q.setObject(3,responsavel);q.setString(4,decisao);q.setString(5,motivo);q.setBigDecimal(6,valor);q.executeUpdate();}
   if("COBRAR".equals(decisao)){
    UUID comando=UUID.randomUUID();var payload=new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode().put("operationId",operacao.toString()).put("valor",valor).put("responsavelId",responsavel.toString()).put("motivo",motivo);
    try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarCobranca',CAST(? AS jsonb),'dgcar.comandos.v1','billing.cobranca.solicitar.v4',?,?,4)")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,payload.toString());q.setString(4,cancelamento.toString());q.setObject(5,operacao);q.executeUpdate();}
    try(var q=c.prepareStatement("UPDATE os_cancelamento_decisoes_financeiras SET comando_id=? WHERE operacao_id=?")){q.setObject(1,comando);q.setObject(2,operacao);q.executeUpdate();}
   }
   String novoEstado="DISPENSAR".equals(decisao)?"CONCLUIDA":"COBRAR".equals(decisao)?"AGUARDANDO_COBRANCA_CANCELAMENTO":"REVISAO_FINANCEIRA";
   try(var q=c.prepareStatement("UPDATE os_cancelamentos SET estado=?,cancelado_em=CASE WHEN ?='CONCLUIDA' THEN CURRENT_TIMESTAMP ELSE NULL END WHERE operacao_id=?")){q.setString(1,novoEstado);q.setString(2,novoEstado);q.setObject(3,cancelamento);q.executeUpdate();}
   String novaEtapa="DISPENSAR".equals(decisao)?"CANCELADA":"COBRAR".equals(decisao)?"COBRANCA_CANCELAMENTO_PENDENTE":"DECISAO_FINANCEIRA_CANCELAMENTO";
   FechamentoRepository.transicao(c,saga,os,versao,novaEtapa,"DISPENSAR".equals(decisao)?"CANCELADA":"AGUARDANDO_PECAS","DECISAO_FINANCEIRA_"+decisao);
   if("DISPENSAR".equals(decisao))try(var q=c.prepareStatement("""
    INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao)
    SELECT ?,?,'SolicitarNotificacao',jsonb_build_object('notificationId',?::text,'clienteId',o.cliente_id,'tipo','STATUS_OS','assunto','Atualização da OS: CANCELADA','corpo',replace(?::text,o.id::text,o.numero)),'dgcar.comandos.v1','notification.enviar.v1',?,?,2 FROM os_ordens o WHERE o.id=? AND o.cliente_id IS NOT NULL
    """)){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,UUID.randomUUID().toString());q.setString(4,"A ordem de serviço "+os+" foi cancelada.");q.setString(5,cancelamento.toString());q.setObject(6,operacao);q.setObject(7,os);if(q.executeUpdate()!=1)throw new SQLException("OS sem cliente obrigatório");}
   c.commit();return true;
  }catch(SQLException|RuntimeException ex){c.rollback();throw ex;}}
 }
}
