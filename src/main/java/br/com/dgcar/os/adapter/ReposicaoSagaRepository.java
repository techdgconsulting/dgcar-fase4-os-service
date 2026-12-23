package br.com.dgcar.os.adapter;

import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Inbox de reposição e retomada transacional das Sagas que aguardam peças. */
public final class ReposicaoSagaRepository {
 private final DataSource banco;
 public ReposicaoSagaRepository(DataSource banco){this.banco=Objects.requireNonNull(banco);}
 public void receber(UUID mensagem,UUID operacao,long peca,String conteudo)throws SQLException{
  Objects.requireNonNull(mensagem);Objects.requireNonNull(operacao);if(peca<=0||conteudo==null)throw new IllegalArgumentException("Reposição inválida");
  try(var c=banco.getConnection()){
   try(var p=c.prepareStatement("INSERT INTO os_eventos_reposicao(mensagem_id,operacao_id,peca_id,conteudo) VALUES (?,?,?,CAST(? AS jsonb)) ON CONFLICT DO NOTHING")){
    p.setObject(1,mensagem);p.setObject(2,operacao);p.setLong(3,peca);p.setString(4,conteudo);if(p.executeUpdate()==1)return;
   }
   try(var p=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_eventos_reposicao WHERE mensagem_id=? AND operacao_id=? AND peca_id=? AND conteudo=CAST(? AS jsonb))")){
    p.setObject(1,mensagem);p.setObject(2,operacao);p.setLong(3,peca);p.setString(4,conteudo);try(var r=p.executeQuery()){r.next();if(!r.getBoolean(1))throw new IllegalArgumentException("Evento de reposição conflitante");}
   }
  }
 }
 public boolean retentarUma()throws SQLException{
  try(var c=banco.getConnection()){
   c.setAutoCommit(false);
   try{
    UUID saga,ordem,mensagem,anterior;long versao;String payload,correlacao;
    try(var q=c.prepareStatement("""
      SELECT s.id,o.id,s.versao,e.mensagem_id,s.tentativa_reserva,b.payload::text,b.correlation_id
      FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id
      JOIN os_outbox b ON b.saga_id=s.id AND b.tipo='SolicitarReservaPecas' AND b.payload->>'operationId'=s.tentativa_reserva::text
      JOIN os_eventos_reposicao e ON e.recebido_em>=b.criado_em
       AND b.payload->'itens' @> jsonb_build_array(jsonb_build_object('pecaId',e.peca_id))
      WHERE s.etapa='PECAS' AND o.status='AGUARDANDO_PECAS'
       AND NOT EXISTS(SELECT 1 FROM os_retentativas_reposicao r WHERE r.mensagem_id=e.mensagem_id AND r.saga_id=s.id)
      ORDER BY e.recebido_em,e.mensagem_id,s.id FOR UPDATE OF s,o SKIP LOCKED LIMIT 1
      """)){
     try(var r=q.executeQuery()){if(!r.next()){c.commit();return false;}saga=r.getObject(1,UUID.class);ordem=r.getObject(2,UUID.class);versao=r.getLong(3);mensagem=r.getObject(4,UUID.class);anterior=r.getObject(5,UUID.class);payload=r.getString(6);correlacao=r.getString(7);}
    }
    UUID nova=UUID.randomUUID();
    try(var p=c.prepareStatement("INSERT INTO os_retentativas_reposicao(mensagem_id,saga_id,tentativa_anterior,tentativa_nova) VALUES (?,?,?,?)")){p.setObject(1,mensagem);p.setObject(2,saga);p.setObject(3,anterior);p.setObject(4,nova);p.executeUpdate();}
    try(var p=c.prepareStatement("UPDATE os_sagas SET etapa='RESERVA',tentativa_reserva=?,versao=versao+1 WHERE id=?")){p.setObject(1,nova);p.setObject(2,saga);p.executeUpdate();}
    try(var p=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,?,'RETENTAR_RESERVA_REPOSICAO','AGUARDANDO_PECAS','RESERVA')")){p.setObject(1,saga);p.setLong(2,versao+1);p.executeUpdate();}
    try(var p=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,causation_id,versao) VALUES (?,?,'SolicitarReservaPecas',jsonb_set(CAST(? AS jsonb),'{operationId}',to_jsonb(CAST(? AS text))),'dgcar.comandos.v1','catalog.reserva.solicitar.v2',?,?,2)")){
     p.setObject(1,UUID.randomUUID());p.setObject(2,saga);p.setString(3,payload);p.setString(4,nova.toString());p.setString(5,correlacao);p.setObject(6,mensagem);p.executeUpdate();
    }
    c.commit();return true;
   }catch(SQLException|RuntimeException ex){try{c.rollback();}catch(SQLException rollback){ex.addSuppressed(rollback);}throw ex;}
  }
 }
}
