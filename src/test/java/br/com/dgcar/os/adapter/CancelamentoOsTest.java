package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import br.com.dgcar.os.application.AprovacaoOrcamentoService;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class CancelamentoOsTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void recusaInicialExigeDecisaoERegistraCancelamentoUmaVez()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  var base=new PostgresSagaRepository(db);UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),chave=UUID.randomUUID();base.criar(os,saga,Duration.ofDays(7),1);
  base.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
  base.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});base.registrarOrcamentoEsperado(saga,os,101,1);
  var cred=new CredenciaisTeste();String token=cred.token("ATENDENTE",Instant.now());var auth=cred.autorizador();var service=new AberturaOsService(db,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);var repo=new CancelamentoOsRepository(db);var client=HttpClient.newHttpClient();
  try(var api=ApiLocalOs.iniciar(service,0,auth,null,null,repo)){
   var uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/cancelamento");
   var req=request(uri,token,chave,"{\"motivo\":\"Cliente recusou o orçamento\"}");
   assertEquals(403,client.send(request(uri,cred.token("MECANICO",Instant.now()),chave,"{\"motivo\":\"recusa\"}"),HttpResponse.BodyHandlers.discarding()).statusCode());
   assertEquals(400,client.send(request(uri,token,chave,"{\"motivo\":\"  \"}"),HttpResponse.BodyHandlers.discarding()).statusCode());
   assertEquals(409,client.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());
   var recusa=new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,101,1,"corr",List.of());assertTrue(new AprovacaoOrcamentoService(base).recusar(recusa));
   try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_cancelamento CHECK (payload->>'assunto' IS DISTINCT FROM 'Atualização da OS: CANCELADA') NOT VALID");}
   try{assertEquals(503,client.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());
    try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.status,s.etapa,(SELECT count(*) FROM os_cancelamentos WHERE saga_id=s.id) FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id=?")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("AGUARDANDO_APROVACAO",r.getString(1));assertEquals("DECISAO_OPERACIONAL",r.getString(2));assertEquals(0,r.getInt(3));}}
   }finally{try(var c=db.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_cancelamento");}}
   assertEquals(201,client.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,client.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());
   assertEquals(409,client.send(request(uri,token,chave,"{\"motivo\":\"Outro motivo\"}"),HttpResponse.BodyHandlers.discarding()).statusCode());
   try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.status,s.etapa,x.responsavel_id,x.motivo,(SELECT count(*) FROM os_historico WHERE saga_id=s.id AND acao='OS_CANCELADA'),b.payload->>'assunto',b.causation_id FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id JOIN os_cancelamentos x ON x.os_id=o.id JOIN os_outbox b ON b.saga_id=s.id AND b.tipo='SolicitarNotificacao' WHERE o.id=?")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("CANCELADA",r.getString(1));assertEquals("CANCELADA",r.getString(2));assertEquals(auth.operadorId(List.of(token)),r.getObject(3,UUID.class));assertEquals("Cliente recusou o orçamento",r.getString(4));assertEquals(1,r.getInt(5));assertTrue(r.getString(6).contains("CANCELADA"));assertEquals(chave,r.getObject(7,UUID.class));assertFalse(r.next());}}
  }
 }
 @Test void impedeCancelamentoDeComplementoOuSemRecusaCorrelacionada()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID();var base=new PostgresSagaRepository(db);base.criar(os,saga,Duration.ofDays(7),1);
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_APROVACAO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='DECISAO_OPERACIONAL',complemento=true WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
  }
  var repo=new CancelamentoOsRepository(db);assertThrows(IllegalStateException.class,()->repo.cancelar(os,UUID.randomUUID(),UUID.randomUUID(),"Decisão"));
  try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_sagas SET complemento=false WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
  assertThrows(IllegalStateException.class,()->repo.cancelar(os,UUID.randomUUID(),UUID.randomUUID(),"Sem recusa correlacionada"));
  try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_sagas SET etapa='APROVACAO' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
  base.registrarOrcamentoEsperado(saga,os,42,1);new AprovacaoOrcamentoService(base).recusar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,os,42,1,"corr",List.of()));
  try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarReservaPecas','{}')")){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.executeUpdate();}
  assertThrows(IllegalStateException.class,()->repo.cancelar(os,UUID.randomUUID(),UUID.randomUUID(),"Reserva ainda pode estar ativa"));
 }
 @Test void cancelaEsperaInicialSomenteAposConfirmacaoDeEstoqueInsuficiente()throws Exception{
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),tentativa=UUID.randomUUID(),msg=UUID.randomUUID(),operacao=UUID.randomUUID(),responsavel=UUID.randomUUID();var base=new PostgresSagaRepository(db);base.criar(os,saga,Duration.ofDays(7),1);
  base.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
  base.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
  base.executar(saga,"RESERVA",s->{s.aprovarComPecas(tentativa);return new PostgresSagaRepository.Resultado(true,new PostgresSagaRepository.Mensagem(UUID.randomUUID(),"SolicitarReservaPecas",2,"dgcar.comandos.v1","catalog.reserva.solicitar.v2","corr",null,"{\"operationId\":\""+tentativa+"\",\"orcamentoId\":100,\"orcamentoVersao\":1}"));});
  var cancelamento=new CancelamentoOsRepository(db);assertThrows(IllegalStateException.class,()->cancelamento.cancelar(os,operacao,responsavel,"Sem peças"));
  String conteudo="{\"payload\":{\"operationId\":\""+tentativa+"\"}}";
  new RespostaCatalogRepository(db).processar(new RespostaCatalogRepository.Resposta(msg,saga,os,"EstoqueInsuficiente",tentativa,null,100,1,"corr",Instant.now(),conteudo));
  try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_sagas SET complemento=true WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
  assertThrows(IllegalStateException.class,()->cancelamento.cancelar(os,operacao,responsavel,"Sem peças"));
  try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_sagas SET complemento=false WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
  UUID outra=UUID.randomUUID();try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarReservaPecas',jsonb_build_object('operationId',?::text))")){q.setObject(1,UUID.randomUUID());q.setObject(2,saga);q.setString(3,outra.toString());q.executeUpdate();}
  assertThrows(IllegalStateException.class,()->cancelamento.cancelar(os,operacao,responsavel,"Sem peças"));
  try(var c=db.getConnection();var q=c.prepareStatement("DELETE FROM os_outbox WHERE saga_id=? AND payload->>'operationId'=?")){q.setObject(1,saga);q.setString(2,outra.toString());q.executeUpdate();}
  assertTrue(cancelamento.cancelar(os,operacao,responsavel,"Sem peças"));assertFalse(cancelamento.cancelar(os,operacao,responsavel,"Sem peças"));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT o.status,s.etapa,(SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND tipo='SolicitarNotificacao') FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id=?")){q.setObject(1,os);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("CANCELADA",r.getString(1));assertEquals("CANCELADA",r.getString(2));assertEquals(1,r.getInt(3));}}
 }
 private static HttpRequest request(URI uri,String token,UUID chave,String body){return HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",chave.toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();}
}
