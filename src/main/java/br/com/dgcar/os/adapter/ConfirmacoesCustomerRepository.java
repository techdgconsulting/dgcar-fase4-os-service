package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import java.sql.SQLException;
import java.util.Objects;
import java.util.UUID;
import javax.sql.DataSource;

/** Confirmações persistidas com a abertura; uma chamada remota pode ser repetida. */
public final class ConfirmacoesCustomerRepository {
 @FunctionalInterface public interface Confirmador { void confirmar(UUID requisicao,UUID ordem,long cliente,long veiculo); }
 private final DataSource banco;
 private final Confirmador confirmador;
 public ConfirmacoesCustomerRepository(DataSource banco,Confirmador confirmador){this.banco=Objects.requireNonNull(banco);this.confirmador=Objects.requireNonNull(confirmador);}
 public boolean processarUma() throws SQLException,InterruptedException {
  try(var c=banco.getConnection()){
   c.setAutoCommit(false);
   try{
    UUID requisicao,ordem;long cliente,veiculo;
    try(var q=c.prepareStatement("""
      SELECT a.requisicao_id,a.ordem_id,a.cliente_id,a.veiculo_id
      FROM os_confirmacoes_abertura_customer p JOIN os_aberturas a ON a.requisicao_id=p.requisicao_id
      WHERE p.confirmada_em IS NULL AND p.divergente_em IS NULL AND p.proxima_tentativa_em<=clock_timestamp()
      ORDER BY p.proxima_tentativa_em,p.requisicao_id FOR UPDATE OF p SKIP LOCKED LIMIT 1
      """);var r=q.executeQuery()){
     if(!r.next()){c.commit();return false;}
     requisicao=r.getObject(1,UUID.class);ordem=r.getObject(2,UUID.class);cliente=r.getLong(3);veiculo=r.getLong(4);
    }
    String atualizacao;
    try{confirmador.confirmar(requisicao,ordem,cliente,veiculo);atualizacao="confirmada_em=clock_timestamp()";}
    catch(ClienteReservaCustomer.ConflitoReserva ex){atualizacao="divergente_em=clock_timestamp()";}
    catch(AberturaOsService.CustomerIndisponivel ex){if(Thread.currentThread().isInterrupted())throw new InterruptedException();atualizacao="proxima_tentativa_em=clock_timestamp()+interval '30 seconds'";}
    try(var q=c.prepareStatement("UPDATE os_confirmacoes_abertura_customer SET tentativas=tentativas+1,"+atualizacao+" WHERE requisicao_id=?")){q.setObject(1,requisicao);if(q.executeUpdate()!=1)throw new SQLException("Confirmação não encontrada");}
    c.commit();return true;
   }catch(SQLException|RuntimeException|InterruptedException ex){try{c.rollback();}catch(SQLException falha){ex.addSuppressed(falha);}throw ex;}
  }
 }
}
