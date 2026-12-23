package br.com.dgcar.os.adapter;

import java.time.Duration;
import java.util.UUID;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class MigracaoVinculosTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void recuperaSomenteAprovacoesEReservasAplicadas()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());
  Flyway.configure().dataSource(db).target("14").load().migrate();
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),aprovacao=UUID.randomUUID(),recusa=UUID.randomUUID(),reserva=UUID.randomUUID(),operacao=UUID.randomUUID(),evento=UUID.randomUUID();
  new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7), 1);
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aprovacoes(mensagem_id,saga_id,os_id,conteudo) VALUES (?,?,?,jsonb_build_object('orcamentoId',1,'orcamentoVersao',1,'itens',jsonb_build_array(jsonb_build_object('pecaId',7,'quantidade',2)))),(?,?,?,jsonb_build_object('tipo','OrcamentoRecusado','orcamentoId',2,'orcamentoVersao',2,'itens','[]'::jsonb))")){q.setObject(1,aprovacao);q.setObject(2,saga);q.setObject(3,os);q.setObject(4,recusa);q.setObject(5,saga);q.setObject(6,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_catalog(mensagem_id,saga_id,os_id,tipo,resultado,conteudo) VALUES (?,?,?,'PecasReservadas','APLICADA',jsonb_build_object('payload',jsonb_build_object('operationId',?::text,'reservaId',?::text,'orcamentoId',1,'orcamentoVersao',1))),(?,?,?,'PecasReservadas','RECONCILIAR','{}')")){q.setObject(1,evento);q.setObject(2,saga);q.setObject(3,os);q.setString(4,operacao.toString());q.setString(5,reserva.toString());q.setObject(6,UUID.randomUUID());q.setObject(7,saga);q.setObject(8,os);q.executeUpdate();}
  }
  MigracoesOs.aplicar(db);
  try(var c=db.getConnection();var q=c.createStatement();var r=q.executeQuery("SELECT (SELECT count(*) FROM os_orcamentos_aprovados),(SELECT count(*) FROM os_reservas_confirmadas),(SELECT itens->0->>'quantidade' FROM os_orcamentos_aprovados),(SELECT reserva_id FROM os_reservas_confirmadas)")){assertTrue(r.next());assertEquals(1,r.getInt(1));assertEquals(1,r.getInt(2));assertEquals("2",r.getString(3));assertEquals(reserva,r.getObject(4,UUID.class));}
  UUID aprovacao2=UUID.randomUUID(),reserva2=UUID.randomUUID(),operacao2=UUID.randomUUID(),evento2=UUID.randomUUID();
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aprovacoes(mensagem_id,saga_id,os_id,conteudo) VALUES (?,?,?,'{}')")){q.setObject(1,aprovacao2);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_orcamentos_aprovados(saga_id,os_id,orcamento_id,orcamento_versao,mensagem_id,itens) VALUES (?,?,2,2,?,'[{\"pecaId\":7,\"quantidade\":1}]')")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,aprovacao2);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_catalog(mensagem_id,saga_id,os_id,tipo,resultado,conteudo) VALUES (?,?,?,'PecasReservadas','APLICADA','{}')")){q.setObject(1,evento2);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_reservas_confirmadas(saga_id,os_id,orcamento_id,orcamento_versao,reserva_id,operacao_id,mensagem_id) VALUES (?,?,2,2,?,?,?)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,reserva2);q.setObject(4,operacao2);q.setObject(5,evento2);q.executeUpdate();}
  }
  var plano=new PlanoConciliacaoRepository();
  try(var c=db.getConnection()){
   assertThrows(IllegalArgumentException.class,()->plano.calcular(c,saga,java.util.List.of()));c.setAutoCommit(false);
   var uso=new br.com.dgcar.os.domain.DistribuicaoPecas.Uso(reserva,java.util.List.of(new br.com.dgcar.os.domain.DistribuicaoPecas.Item(7,1)));
   var uso2=new br.com.dgcar.os.domain.DistribuicaoPecas.Uso(reserva2,java.util.List.of());
   var resultado=plano.calcular(c,saga,java.util.List.of(uso,uso2));assertEquals(2,resultado.size());assertEquals(1,resultado.get(0).orcamentoId());assertEquals(reserva,resultado.get(0).reservaId());assertEquals(2,resultado.get(1).orcamentoId());assertEquals(reserva2,resultado.get(1).reservaId());
   assertThrows(IllegalArgumentException.class,()->plano.calcular(c,saga,java.util.List.of()));c.rollback();
  }
 }
}
