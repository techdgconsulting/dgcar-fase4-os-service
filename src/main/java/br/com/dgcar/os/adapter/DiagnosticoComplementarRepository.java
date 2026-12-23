package br.com.dgcar.os.adapter;

import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Solicita um diagnóstico adicional sem acessar o banco de outro serviço. */
public final class DiagnosticoComplementarRepository {
 private final DataSource db;
 public DiagnosticoComplementarRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public boolean solicitar(UUID os,UUID operacao,UUID responsavel,String motivo)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);
  if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim()))throw new IllegalArgumentException("Motivo inválido");
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID saga;long versao;String etapa,status;
   try(var q=c.prepareStatement("SELECT s.id,s.versao,s.etapa,o.status FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE o.id=? FOR UPDATE OF s,o")){q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("OS não encontrada");saga=r.getObject(1,UUID.class);versao=r.getLong(2);etapa=r.getString(3);status=r.getString(4);}}
   try(var q=c.prepareStatement("SELECT os_id,responsavel_id,motivo FROM os_diagnosticos_complementares WHERE operacao_id=?")){q.setObject(1,operacao);try(var r=q.executeQuery()){if(r.next()){if(!os.equals(r.getObject(1,UUID.class))||!responsavel.equals(r.getObject(2,UUID.class))||!motivo.equals(r.getString(3)))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   if(!"EXECUCAO".equals(etapa)||!"EM_EXECUCAO".equals(status))throw new IllegalStateException("OS não permite diagnóstico complementar");
   try(var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_fechamentos WHERE saga_id=?) OR EXISTS(SELECT 1 FROM os_inbox_fechamento WHERE conteudo->>'sagaId'=? AND conteudo->>'type'='ExecucaoConcluida') OR EXISTS(SELECT 1 FROM os_cancelamentos WHERE saga_id=?)")){q.setObject(1,saga);q.setString(2,saga.toString());q.setObject(3,saga);try(var r=q.executeQuery()){r.next();if(r.getBoolean(1))throw new IllegalStateException("Conclusão ou cancelamento pendente");}}
   int proxima;
   try(var q=c.prepareStatement("SELECT COALESCE(max((payload->>'orcamentoVersao')::bigint),0)+1 FROM os_outbox WHERE saga_id=? AND tipo='SolicitarOrcamento'")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();long v=r.getLong(1);if(v<2||v>Integer.MAX_VALUE)throw new IllegalStateException("Versão de orçamento indisponível");proxima=(int)v;}}
   UUID comando=UUID.randomUUID(),diagnostico=UUID.randomUUID();
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao,liberado) VALUES (?,?,'SolicitarDiagnostico',jsonb_build_object('operationId',?::text,'permiteSemItens',true),'dgcar.comandos.v1','execution.diagnostico.solicitar.v2',?,?,2,false)")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,diagnostico.toString());q.setString(4,operacao.toString());q.setObject(5,operacao);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_diagnosticos_complementares(operacao_id,os_id,saga_id,responsavel_id,motivo,versao_orcamento,comando_id) VALUES (?,?,?,?,?,?,?)")){q.setObject(1,operacao);q.setObject(2,os);q.setObject(3,saga);q.setObject(4,responsavel);q.setString(5,motivo);q.setInt(6,proxima);q.setObject(7,comando);q.executeUpdate();}
   new PausaComplementoRepository(db).iniciar(c,saga,operacao);
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='PAUSANDO_COMPLEMENTO',complemento=true,versao=versao+1,solicitacao_diagnostico_id=?,solicitacao_precos_id=NULL,diagnostico_orcamento_versao=? WHERE id=?")){q.setObject(1,comando);q.setInt(2,proxima);q.setObject(3,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,'PAUSAS_COMPLEMENTO_SOLICITADAS','EM_EXECUCAO','PAUSANDO_COMPLEMENTO')")){q.setObject(1,saga);q.setLong(2,versao+1);q.executeUpdate();}c.commit();return true;
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
}
