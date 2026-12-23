package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class PagamentoSagaRepositoryTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void correlacionaTentativasERecusaEventosAtrasados()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);var repo=new PagamentoSagaRepository(db);var json=new ObjectMapper();
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),charge=UUID.randomUUID(),chargeEvent=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7), 1);
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='PAGAMENTO' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_PAGAMENTO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_resultado_cobranca(mensagem_id,conteudo,resultado) VALUES (?,'{}','APLICADA')")){q.setObject(1,chargeEvent);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_controle_pagamento(saga_id,os_id,cobranca_id,evento_cobranca_id,correlation_id,valor) VALUES (?,?,?,?,'corr',42.50)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,charge);q.setObject(4,chargeEvent);q.executeUpdate();}
  }
  UUID attempt=UUID.randomUUID();assertTrue(repo.solicitar(os,attempt,"rejected","PIX"));assertFalse(repo.solicitar(os,attempt,"rejected","PIX"));assertThrows(IllegalStateException.class,()->repo.solicitar(os,attempt,"rejected","BOLETO"));assertThrows(IllegalStateException.class,()->repo.solicitar(os,UUID.randomUUID(),"approved","PIX"));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT t.metodo_pagamento,b.payload->>'metodoPagamento' FROM os_tentativas_pagamento t JOIN os_outbox b ON b.id=t.comando_id WHERE t.operacao_id=?")){q.setObject(1,attempt);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("PIX",r.getString(1));assertEquals("PIX",r.getString(2));}}
  UUID command=command(db,attempt);var result=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","PagamentoRecusado").put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",command.toString()).put("correlationId","corr");result.putObject("payload").put("operationId",attempt.toString()).put("cobrancaId",charge.toString()).put("valor",new BigDecimal("42.50"));
  var wrong=result.deepCopy();wrong.put("messageId",UUID.randomUUID().toString());((com.fasterxml.jackson.databind.node.ObjectNode)wrong.path("payload")).put("valor",new BigDecimal("99.00"));repo.receber(wrong);assertEquals("AGUARDANDO_PAGAMENTO",status(db,os));
  repo.receber(result);repo.receber(result);UUID next=UUID.randomUUID();assertTrue(repo.solicitar(os,next,"approved"));
  var late=result.deepCopy();late.put("messageId",UUID.randomUUID().toString());repo.receber(late);assertEquals("AGUARDANDO_PAGAMENTO",status(db,os));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(0,r.getInt(1));}}
  var success=json.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","PagamentoAprovado").put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",command(db,next).toString()).put("correlationId","corr");success.putObject("payload").put("operationId",next.toString()).put("cobrancaId",charge.toString()).put("valor",new BigDecimal("42.50"));
  try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_retirada CHECK (tipo <> 'SolicitarNotificacao')");}
  try{assertThrows(java.sql.SQLException.class,()->repo.receber(success));assertEquals("AGUARDANDO_PAGAMENTO",status(db,os));
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT (SELECT status FROM os_tentativas_pagamento WHERE operacao_id=?),(SELECT count(*) FROM os_inbox_resultado_pagamento WHERE mensagem_id=?)")){q.setObject(1,next);q.setObject(2,UUID.fromString(success.path("messageId").asText()));try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("PENDENTE",r.getString(1));assertEquals(0,r.getInt(2));}}
  }finally{try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_retirada");}}
  repo.receber(success);repo.receber(success);assertEquals("AGUARDANDO_RETIRADA",status(db,os));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT payload->>'clienteId',payload->>'tipo',payload->>'assunto',payload->>'corpo',correlation_id,causation_id FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao'")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("1",r.getString(1));assertEquals("STATUS_OS",r.getString(2));assertTrue(r.getString(3).contains("AGUARDANDO_RETIRADA"));assertTrue(r.getString(4).contains("aguardando retirada"));assertEquals("corr",r.getString(5));assertEquals(UUID.fromString(success.path("messageId").asText()),r.getObject(6,UUID.class));assertFalse(r.next());}}
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT resultado,count(*) FROM os_inbox_resultado_pagamento WHERE conteudo->>'sagaId'=? GROUP BY resultado")){q.setString(1,saga.toString());try(var r=q.executeQuery()){int applied=0,reconcile=0;while(r.next()){if("APLICADA".equals(r.getString(1)))applied=r.getInt(2);else reconcile=r.getInt(2);}assertEquals(2,applied);assertEquals(2,reconcile);}}
 }
 private static UUID command(PGSimpleDataSource db,UUID op)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT comando_id FROM os_tentativas_pagamento WHERE operacao_id=?")){q.setObject(1,op);try(var r=q.executeQuery()){assertTrue(r.next());return r.getObject(1,UUID.class);}}}
 private static String status(PGSimpleDataSource db,UUID os)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT status FROM os_ordens WHERE id=?")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());return r.getString(1);}}}
}
