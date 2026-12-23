package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class RecuperacaoConclusaoPausaTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Test void recuperaConclusaoCorrelacionadaUmaVezEAguardaEvidencias()throws Exception {
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),exec=UUID.randomUUID(),comando=UUID.randomUUID(),diagnostico=UUID.randomUUID(),complemento=UUID.randomUUID(),pausa=UUID.randomUUID(),recusa=UUID.randomUUID(),conclusao=UUID.randomUUID(),reserva=UUID.randomUUID(),aprovacao=UUID.randomUUID(),eventoReserva=UUID.randomUUID();
  new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7),1);
  try(var c=db.getConnection()) {
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_CONCILIACAO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,correlation_id) VALUES (?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text,'orcamentoId',3,'orcamentoVersao',1,'reservaId',?::text),'c'),(?,?,'SolicitarDiagnostico','{}','c'),(?,?,'SolicitarPausa','{}','c')")){q.setObject(1,comando);q.setObject(2,saga);q.setString(3,exec.toString());q.setString(4,reserva.toString());q.setObject(5,diagnostico);q.setObject(6,saga);q.setObject(7,pausa);q.setObject(8,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='REVISAO_PAUSA_COMPLEMENTO',solicitacao_execucao=?,solicitacao_diagnostico_id=? WHERE id=?")){q.setObject(1,exec);q.setObject(2,diagnostico);q.setObject(3,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_diagnosticos_complementares(operacao_id,os_id,saga_id,responsavel_id,motivo,versao_orcamento,comando_id) VALUES (?,?,?,?,'Complemento',2,?)")){q.setObject(1,complemento);q.setObject(2,os);q.setObject(3,saga);q.setObject(4,UUID.randomUUID());q.setObject(5,diagnostico);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('causationId',?::text),'APLICADA')")){q.setObject(1,UUID.randomUUID());q.setString(2,comando.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_pausas(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('type','PausaRecusada','sagaId',?::text,'osId',?::text,'causationId',?::text,'correlationId',?::text,'payload',jsonb_build_object('motivo','EXECUCAO_CONCLUIDA','executionOperationId',?::text)),'APLICADA')")){q.setObject(1,recusa);q.setString(2,saga.toString());q.setString(3,os.toString());q.setString(4,pausa.toString());q.setString(5,complemento.toString());q.setString(6,exec.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_complemento_pausas(complemento_id,execucao_id,comando_id,estado,evento_id) VALUES (?,?,?,'RECUSADA',?)")){q.setObject(1,complemento);q.setObject(2,exec);q.setObject(3,pausa);q.setObject(4,recusa);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aprovacoes(mensagem_id,saga_id,os_id,conteudo) VALUES (?,?,?,'{}')")){q.setObject(1,aprovacao);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_orcamentos_aprovados(saga_id,os_id,orcamento_id,orcamento_versao,mensagem_id,itens) VALUES (?,?,3,1,?,'[]')")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,aprovacao);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_catalog(mensagem_id,saga_id,os_id,tipo,conteudo,resultado) VALUES (?,?,?,'PecasReservadas','{}','APLICADA')")){q.setObject(1,eventoReserva);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_reservas_confirmadas(saga_id,os_id,orcamento_id,orcamento_versao,reserva_id,operacao_id,mensagem_id) VALUES (?,?,3,1,?,?,?)")){q.setObject(1,saga);q.setObject(2,os);q.setObject(3,reserva);q.setObject(4,UUID.randomUUID());q.setObject(5,eventoReserva);q.executeUpdate();}
  }
  var cred=new CredenciaisTeste();var abertura=new AberturaOsService(db,Duration.ofDays(7),(a,b,c)->true);UUID op=UUID.randomUUID();String body="{\"conclusaoId\":\""+conclusao+"\",\"motivo\":\"Conclusão conferida\"}";
  try(var api=ApiLocalOs.iniciar(abertura,0,cred.autorizador(),null,null,new CancelamentoOsRepository(db))) {
   var http=HttpClient.newHttpClient();var uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/diagnostico-complementar/recuperar-conclusao");String token=cred.token("ATENDENTE",Instant.now());
   var req=HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",op.toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body)).build();assertEquals(409,http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());
   var evento=new ObjectMapper().createObjectNode().put("messageId",conclusao.toString()).put("type","ExecucaoConcluida").put("version",1).put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",comando.toString()).put("correlationId","c");evento.putObject("payload").put("operationId",exec.toString()).put("orcamentoId",3).put("orcamentoVersao",1).put("reservaId",reserva.toString()).putArray("pecasUtilizadas").addObject().put("pecaId",1).put("quantidade",2);
   try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO os_inbox_fechamento(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR')")){q.setObject(1,conclusao);q.setString(2,evento.toString());q.executeUpdate();}
   try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_inbox_fechamento SET conteudo=jsonb_set(conteudo,'{payload,operationId}',to_jsonb(?::text)) WHERE mensagem_id=?")){q.setString(1,UUID.randomUUID().toString());q.setObject(2,conclusao);q.executeUpdate();}assertEquals(409,http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());
   try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_inbox_fechamento SET conteudo=CAST(? AS jsonb) WHERE mensagem_id=?")){q.setString(1,evento.toString());q.setObject(2,conclusao);q.executeUpdate();}
   var pool=java.util.concurrent.Executors.newFixedThreadPool(2);var inicio=new java.util.concurrent.CountDownLatch(1);
   try{var a=pool.submit(()->{inicio.await();return http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode();});var b=pool.submit(()->{inicio.await();return http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode();});inicio.countDown();assertEquals(java.util.Set.of(200,202),java.util.Set.of(a.get(),b.get()));}finally{pool.shutdownNow();}
   assertEquals(200,http.send(req,HttpResponse.BodyHandlers.discarding()).statusCode());
   var conflitante=HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",op.toString()).header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofString(body.replace("conferida","divergente"))).build();assertEquals(409,http.send(conflitante,HttpResponse.BodyHandlers.discarding()).statusCode());
  }
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT s.etapa,i.resultado,(SELECT count(*) FROM os_recuperacoes_conclusao_pausa WHERE saga_id=s.id),(SELECT count(*) FROM os_outbox WHERE saga_id=s.id AND tipo='RegistrarUsoPecas') FROM os_sagas s JOIN os_inbox_fechamento i ON i.mensagem_id=? WHERE s.id=?")){q.setObject(1,conclusao);q.setObject(2,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("BAIXA_ESTOQUE",r.getString(1));assertEquals("APLICADA",r.getString(2));assertEquals(1,r.getInt(3));assertEquals(1,r.getInt(4));}}
 }
}
