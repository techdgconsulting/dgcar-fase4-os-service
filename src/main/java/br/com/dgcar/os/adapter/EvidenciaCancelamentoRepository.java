package br.com.dgcar.os.adapter;

import br.com.dgcar.os.domain.DistribuicaoPecas;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Registra evidência de consumo sem presumir uma movimentação no Catalog. */
public final class EvidenciaCancelamentoRepository {
 private static final ObjectMapper JSON=new ObjectMapper();
 private final DataSource db;
 public EvidenciaCancelamentoRepository(DataSource db){this.db=Objects.requireNonNull(db);}
 public boolean registrar(UUID os,UUID operacao,UUID responsavel,String motivo,List<DistribuicaoPecas.Uso> usos)throws SQLException{
  Objects.requireNonNull(os);Objects.requireNonNull(operacao);Objects.requireNonNull(responsavel);Objects.requireNonNull(usos);
  if(motivo==null||motivo.isBlank()||motivo.length()>500||!motivo.equals(motivo.trim())||usos.size()>500)throw new IllegalArgumentException("Evidência inválida");
  var normalizados=usos.stream().sorted(java.util.Comparator.comparing(u->u.reservaId().toString())).map(u->new DistribuicaoPecas.Uso(u.reservaId(),u.pecas().stream().sorted(java.util.Comparator.comparingLong(DistribuicaoPecas.Item::pecaId)).toList())).toList();
  var corpo=JSON.createArrayNode();for(var uso:normalizados){var item=corpo.addObject().put("reservaId",uso.reservaId().toString());var pecas=item.putArray("pecas");for(var p:uso.pecas())pecas.addObject().put("pecaId",p.pecaId()).put("quantidade",p.quantidade());}
  try(var c=db.getConnection()){c.setAutoCommit(false);try{
   UUID cancelamento,saga;
   try(var q=c.prepareStatement("SELECT x.operacao_id,x.saga_id FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id WHERE x.os_id=? FOR UPDATE OF x,s,o")){q.setObject(1,os);try(var r=q.executeQuery()){if(!r.next())throw new IllegalStateException("Cancelamento não encontrado");cancelamento=r.getObject(1,UUID.class);saga=r.getObject(2,UUID.class);}}
   try(var q=c.prepareStatement("SELECT cancelamento_id,responsavel_id,motivo,usos=CAST(? AS jsonb) FROM os_cancelamento_evidencias WHERE operacao_id=?")){q.setString(1,corpo.toString());q.setObject(2,operacao);try(var r=q.executeQuery()){if(r.next()){if(!cancelamento.equals(r.getObject(1,UUID.class))||!responsavel.equals(r.getObject(2,UUID.class))||!motivo.equals(r.getString(3))||!r.getBoolean(4))throw new IllegalStateException("Operação conflitante");c.commit();return false;}}}
   try(var q=c.prepareStatement("SELECT x.estado='REVISAO_OPERACIONAL' AND s.etapa='INTERRUPCAO_CANCELAMENTO' AND o.status='AGUARDANDO_PECAS' AND NOT EXISTS (SELECT 1 FROM os_cancelamento_interrupcoes i WHERE i.cancelamento_id=x.operacao_id AND i.estado='PENDENTE') AND EXISTS (SELECT 1 FROM os_cancelamento_interrupcoes i WHERE i.cancelamento_id=x.operacao_id AND i.estado='RECUSADA') AND NOT EXISTS (SELECT 1 FROM os_cancelamento_reservas r WHERE r.cancelamento_id=x.operacao_id) AND NOT EXISTS (SELECT 1 FROM os_fechamentos WHERE saga_id=x.saga_id) AND NOT EXISTS (SELECT 1 FROM os_fechamentos_multiplos WHERE saga_id=x.saga_id) FROM os_cancelamentos x JOIN os_sagas s ON s.id=x.saga_id JOIN os_ordens o ON o.id=x.os_id WHERE x.operacao_id=?")){q.setObject(1,cancelamento);try(var r=q.executeQuery()){if(!r.next()||!r.getBoolean(1))throw new IllegalStateException("Cancelamento não permite registrar evidência");}}
   var aprovados=new ArrayList<DistribuicaoPecas.Orcamento>();
   try(var q=c.prepareStatement("SELECT a.orcamento_id,a.orcamento_versao,r.reserva_id,a.itens FROM os_reservas_confirmadas r JOIN os_orcamentos_aprovados a ON a.saga_id=r.saga_id AND a.os_id=r.os_id AND a.orcamento_id=r.orcamento_id AND a.orcamento_versao=r.orcamento_versao WHERE r.saga_id=? ORDER BY a.orcamento_id,a.orcamento_versao")){q.setObject(1,saga);try(var r=q.executeQuery()){while(r.next()){
    JsonNode itens;try{itens=JSON.readTree(r.getString(4));}catch(java.io.IOException e){throw new SQLException("Itens históricos inválidos",e);}if(!itens.isArray())throw new IllegalStateException("Itens históricos inválidos");var pecas=new ArrayList<DistribuicaoPecas.Item>();for(var p:itens){if(!p.path("pecaId").isIntegralNumber()||!p.path("pecaId").canConvertToLong()||!p.path("quantidade").isIntegralNumber()||!p.path("quantidade").canConvertToInt())throw new IllegalStateException("Item histórico inválido");pecas.add(new DistribuicaoPecas.Item(p.path("pecaId").longValue(),p.path("quantidade").intValue()));}aprovados.add(new DistribuicaoPecas.Orcamento(r.getLong(1),r.getInt(2),r.getObject(3,UUID.class),pecas));
   }}}
   try(var q=c.prepareStatement("SELECT count(*) FROM os_reservas_confirmadas WHERE saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();if(r.getInt(1)!=aprovados.size())throw new IllegalStateException("Reserva sem orçamento correspondente");}}
   DistribuicaoPecas.validar(aprovados,normalizados);
   try(var q=c.prepareStatement("INSERT INTO os_cancelamento_evidencias(operacao_id,cancelamento_id,responsavel_id,motivo,usos) VALUES (?,?,?,?,CAST(? AS jsonb))")){q.setObject(1,operacao);q.setObject(2,cancelamento);q.setObject(3,responsavel);q.setString(4,motivo);q.setString(5,corpo.toString());q.executeUpdate();}
   c.commit();return true;
  }catch(SQLException|RuntimeException e){c.rollback();throw e;}}
 }
}
