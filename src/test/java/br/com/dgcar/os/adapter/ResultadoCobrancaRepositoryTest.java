package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class ResultadoCobrancaRepositoryTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void aplicaSucessoOuDivergenciaComCausalidadeEIdempotencia()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);var repo=new ResultadoCobrancaRepository(db);var j=new ObjectMapper();
  for(int caso=0;caso<4;caso++){boolean sucesso=caso%2==0,individual=caso>=2;
   UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),conclusao=UUID.randomUUID(),comando=UUID.randomUUID(),op=UUID.randomUUID();new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7), 1);
   try(var c=db.getConnection()){
    try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_COBRANCA' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
    try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='COBRANCA' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_inbox_fechamento(mensagem_id,conteudo,resultado) VALUES (?,'{}','APLICADA')")){q.setObject(1,conclusao);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao) VALUES (?,?,'SolicitarCobranca',jsonb_build_object('operationId',?::text),'dgcar.comandos.v1',?,'c',?)")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,op.toString());q.setString(4,individual?"billing.cobranca.solicitar.v2":"billing.cobranca.solicitar.v3");q.setInt(5,individual?2:3);q.executeUpdate();}
    String insert=individual?"INSERT INTO os_fechamentos(saga_id,os_id,conclusao_id,orcamento_id,orcamento_versao,correlation_id,etapa,comando_ativo) VALUES (?,?,?,1,1,'c','COBRANCA',?)":"INSERT INTO os_fechamentos_multiplos(saga_id,os_id,conclusao_id,correlation_id,etapa,comando_ativo) VALUES (?,?,?,'c','COBRANCA',?)";
    try(var q=c.prepareStatement(insert)){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,conclusao);q.setObject(4,comando);q.executeUpdate();}
   }
   var n=j.createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type",sucesso?"CobrancaApurada":"CobrancaDivergente").put("sagaId",saga.toString()).put("osId",os.toString()).put("correlationId","c").put("causationId",comando.toString());n.putObject("payload").put("operationId",op.toString()).put("cobrancaId",UUID.randomUUID().toString());
   var divergente=n.deepCopy();divergente.put("messageId",UUID.randomUUID().toString()).put("causationId",UUID.randomUUID().toString());repo.receber(divergente);
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("COBRANCA",r.getString(1));}}
   repo.receber(n);repo.receber(n);var conflito=n.deepCopy();conflito.put("correlationId","outra");assertThrows(IllegalArgumentException.class,()->repo.receber(conflito));
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT s.etapa,o.status,(SELECT count(*) FROM os_inbox_resultado_cobranca WHERE resultado='RECONCILIAR' AND conteudo->>'sagaId'=s.id::text) FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(sucesso?"PAGAMENTO":"DIVERGENCIA_COBRANCA",r.getString(1));assertEquals(sucesso?"AGUARDANDO_PAGAMENTO":"AGUARDANDO_CONCILIACAO",r.getString(2));assertEquals(1,r.getInt(3));}}
  }
 }
}
