package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Processa apenas intenções registradas após o fechamento durável da barreira. */
public final class ReconciliacoesAberturaRepository {
 @FunctionalInterface public interface Cancelador { void cancelar(UUID requisicao,long cliente,long veiculo); }
 private final DataSource banco;private final Cancelador cancelador;
 public ReconciliacoesAberturaRepository(DataSource banco,Cancelador cancelador){this.banco=Objects.requireNonNull(banco);this.cancelador=Objects.requireNonNull(cancelador);}
 public boolean processarUma()throws SQLException,InterruptedException{
  try(var c=banco.getConnection()){c.setAutoCommit(false);try{
   UUID id;long cliente,veiculo;
   try(var q=c.prepareStatement("""
    SELECT r.requisicao_id,r.cliente_id,r.veiculo_id FROM os_reconciliacoes_abertura r
    JOIN os_barreiras_abertura b ON b.requisicao_id=r.requisicao_id AND b.encerrada=true
    WHERE r.concluida_em IS NULL AND r.divergente_em IS NULL AND r.proxima_tentativa_em<=clock_timestamp()
    ORDER BY r.proxima_tentativa_em,r.requisicao_id FOR UPDATE OF r SKIP LOCKED LIMIT 1
    """);var r=q.executeQuery()){if(!r.next()){c.commit();return false;}id=r.getObject(1,UUID.class);cliente=r.getLong(2);veiculo=r.getLong(3);}
   String atualizacao;
   try{cancelador.cancelar(id,cliente,veiculo);atualizacao="concluida_em=clock_timestamp()";}
   catch(ClienteReservaCustomer.ConflitoReserva ex){atualizacao="divergente_em=clock_timestamp()";}
   catch(AberturaOsService.CustomerIndisponivel ex){if(Thread.currentThread().isInterrupted())throw new InterruptedException();atualizacao="proxima_tentativa_em=clock_timestamp()+interval '30 seconds'";}
   try(var q=c.prepareStatement("UPDATE os_reconciliacoes_abertura SET tentativas=tentativas+1,"+atualizacao+" WHERE requisicao_id=?")){q.setObject(1,id);if(q.executeUpdate()!=1)throw new SQLException("Reconciliação não encontrada");}
   c.commit();return true;
  }catch(SQLException|RuntimeException|InterruptedException ex){try{c.rollback();}catch(SQLException falha){ex.addSuppressed(falha);}throw ex;}}
 }
}
