package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers class PausaComplementoRepositoryTest {
 @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final org.testcontainers.containers.GenericContainer<?> rabbit=new org.testcontainers.containers.GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(org.testcontainers.containers.wait.strategy.Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @Test void registraTodasAsExecucoesCorrelacionaEventosERecusaConflitos()throws Exception {
  var db=new PGSimpleDataSource();db.setURL(postgres.getJdbcUrl());db.setUser(postgres.getUsername());db.setPassword(postgres.getPassword());MigracoesOs.aplicar(db);
  UUID os=UUID.randomUUID(),saga=UUID.randomUUID(),complemento=UUID.randomUUID(),diagnostico=UUID.randomUUID(),exec1=UUID.randomUUID(),exec2=UUID.randomUUID(),cmd1=UUID.randomUUID(),cmd2=UUID.randomUUID();
  new PostgresSagaRepository(db).criar(os,saga,Duration.ofDays(7),1);
  try(var c=db.getConnection()) {
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarDiagnostico','{}'),(?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text)),(?,?,'SolicitarExecucao',jsonb_build_object('operationId',?::text))")){q.setObject(1,diagnostico);q.setObject(2,saga);q.setObject(3,cmd1);q.setObject(4,saga);q.setString(5,exec1.toString());q.setObject(6,cmd2);q.setObject(7,saga);q.setString(8,exec2.toString());q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_diagnosticos_complementares(operacao_id,os_id,saga_id,responsavel_id,motivo,versao_orcamento,comando_id) VALUES (?,?,?,?,'motivo',2,?)")){q.setObject(1,complemento);q.setObject(2,os);q.setObject(3,saga);q.setObject(4,UUID.randomUUID());q.setObject(5,diagnostico);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('causationId',?::text),'APLICADA')")){q.setObject(1,UUID.randomUUID());q.setString(2,cmd1.toString());q.executeUpdate();}
  }
  var repo=new PausaComplementoRepository(db);
  try(var c=db.getConnection()){c.setAutoCommit(false);assertThrows(IllegalStateException.class,()->repo.iniciar(c,saga,complemento));c.rollback();}
  try(var c=db.getConnection();var q=c.prepareStatement("INSERT INTO os_inbox_aceite_execucao(mensagem_id,conteudo,resultado) VALUES (?,jsonb_build_object('causationId',?::text),'APLICADA')")){q.setObject(1,UUID.randomUUID());q.setString(2,cmd2.toString());q.executeUpdate();}
  try(var c=db.getConnection()){c.setAutoCommit(false);repo.iniciar(c,saga,complemento);c.commit();}
  UUID pedido;
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT comando_id FROM os_complemento_pausas WHERE complemento_id=? AND execucao_id=?")){q.setObject(1,complemento);q.setObject(2,exec1);try(var r=q.executeQuery()){assertTrue(r.next());pedido=r.getObject(1,UUID.class);}}
  var json=new ObjectMapper().createObjectNode().put("messageId",UUID.randomUUID().toString()).put("type","ExecucaoPausada").put("sagaId",saga.toString()).put("osId",os.toString()).put("causationId",pedido.toString()).put("correlationId",complemento.toString());json.putObject("payload").put("executionOperationId",exec1.toString());
  repo.receber(json);repo.receber(json);var conflitante=json.deepCopy();conflitante.put("correlationId","outro");assertThrows(IllegalArgumentException.class,()->repo.receber(conflitante));
  try(var c=db.getConnection()){c.setAutoCommit(false);assertThrows(IllegalStateException.class,()->repo.iniciarRetomadas(c,saga,complemento));c.rollback();}
  var recusa=json.deepCopy();recusa.put("messageId",UUID.randomUUID().toString());recusa.put("type","PausaRecusada");repo.receber(recusa);
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT (SELECT count(*) FROM os_complemento_pausas WHERE complemento_id=? AND estado='PAUSADA'),(SELECT count(*) FROM os_complemento_pausas WHERE complemento_id=? AND estado='PENDENTE'),(SELECT count(*) FROM os_inbox_pausas WHERE resultado='RECONCILIAR')")){q.setObject(1,complemento);q.setObject(2,complemento);try(var r=q.executeQuery()){r.next();assertEquals(1,r.getInt(1));assertEquals(1,r.getInt(2));assertEquals(1,r.getInt(3));}}
  UUID pedido2;try(var c=db.getConnection();var q=c.prepareStatement("SELECT comando_id FROM os_complemento_pausas WHERE complemento_id=? AND execucao_id=?")){q.setObject(1,complemento);q.setObject(2,exec2);try(var r=q.executeQuery()){assertTrue(r.next());pedido2=r.getObject(1,UUID.class);}}
  var fabrica=new com.rabbitmq.client.ConnectionFactory();fabrica.setHost(rabbit.getHost());fabrica.setPort(rabbit.getMappedPort(5672));fabrica.setUsername("testuser");fabrica.setPassword("testpass");
  try(var conexao=fabrica.newConnection();var canal=conexao.createChannel()) {
   ConsumidorPausaRabbit.declarar(canal);canal.confirmSelect();var consumidor=new ConsumidorPausaRabbit(fabrica,repo,5000);
   var evento=json.deepCopy();evento.put("messageId",UUID.randomUUID().toString());evento.put("version",1);evento.put("occurredAt","2026-01-01T00:00:00Z");evento.put("type","PausaRecusada");evento.put("causationId",pedido2.toString());evento.with("payload").put("executionOperationId",exec2.toString()).put("motivo","EXECUCAO_CONCLUIDA");
   for(int i=0;i<2;i++){canal.basicPublish(ConsumidorPausaRabbit.EXCHANGE,ConsumidorPausaRabbit.ROTA,null,evento.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertTrue(consumidor.consumirUm());}
   var invalido=evento.deepCopy();invalido.put("version",2);canal.basicPublish(ConsumidorPausaRabbit.EXCHANGE,ConsumidorPausaRabbit.ROTA,null,invalido.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertTrue(consumidor.consumirUm());assertNotNull(canal.basicGet(ConsumidorPausaRabbit.FALHAS,true));
   var retomada=evento.deepCopy();retomada.put("messageId",UUID.randomUUID().toString());retomada.put("type","ExecucaoRetomada");retomada.with("payload").put("pauseCommandId",pedido2.toString());canal.basicPublish(ConsumidorPausaRabbit.EXCHANGE,ConsumidorPausaRabbit.ROTA,null,retomada.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));canal.waitForConfirmsOrDie(5000);assertTrue(consumidor.consumirUm());
  }
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT (SELECT count(*) FROM os_complemento_pausas WHERE complemento_id=? AND estado='RECUSADA'),(SELECT count(*) FROM os_inbox_pausas WHERE resultado='RECONCILIAR')")){q.setObject(1,complemento);try(var r=q.executeQuery()){r.next();assertEquals(1,r.getInt(1));assertEquals(2,r.getInt(2));}}
  try(var c=db.getConnection()){c.setAutoCommit(false);repo.iniciarRetomadas(c,saga,complemento);repo.iniciarRetomadas(c,saga,complemento);c.commit();}
  UUID retomadaId;try(var c=db.getConnection();var q=c.prepareStatement("SELECT retomada_comando_id FROM os_complemento_pausas WHERE complemento_id=? AND execucao_id=? AND estado='RETOMADA_PENDENTE'")){q.setObject(1,complemento);q.setObject(2,exec1);try(var r=q.executeQuery()){assertTrue(r.next());retomadaId=r.getObject(1,UUID.class);}}
  var confirmacao=json.deepCopy();confirmacao.put("messageId",UUID.randomUUID().toString());confirmacao.put("type","ExecucaoRetomada");confirmacao.put("causationId",retomadaId.toString());confirmacao.with("payload").put("pauseCommandId",pedido.toString());repo.receber(confirmacao);repo.receber(confirmacao);
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_complemento_pausas WHERE complemento_id=? AND estado='RETOMADA'")){q.setObject(1,complemento);try(var r=q.executeQuery()){r.next();assertEquals(1,r.getInt(1));}}
  var credenciais=new CredenciaisTeste();String token=credenciais.token("ATENDENTE",java.time.Instant.now());UUID responsavel=UUID.fromString(com.nimbusds.jwt.SignedJWT.parse(token.substring(7)).getJWTClaimsSet().getSubject());
  UUID conclusao=UUID.randomUUID(),preparacao=UUID.randomUUID(),reserva1=UUID.randomUUID(),reserva2=UUID.randomUUID();
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_CONCILIACAO' WHERE id=?")){q.setObject(1,os);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='REVISAO_PAUSA_COMPLEMENTO',solicitacao_execucao=?,solicitacao_diagnostico_id=? WHERE id=?")){q.setObject(1,exec2);q.setObject(2,diagnostico);q.setObject(3,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("UPDATE os_outbox SET payload=payload || jsonb_build_object('orcamentoId',3,'orcamentoVersao',2,'reservaId',?::text),correlation_id='c' WHERE id=?")){q.setString(1,reserva2.toString());q.setObject(2,cmd2);q.executeUpdate();}
   var fim=json.deepCopy();fim.put("messageId",conclusao.toString()).put("type","ExecucaoConcluida").put("version",2).put("causationId",cmd2.toString()).put("correlationId","c");var fimPayload=fim.with("payload").put("operationId",exec2.toString()).put("orcamentoId",3).put("orcamentoVersao",2).put("reservaId",reserva2.toString());var reservasFim=fimPayload.putArray("reservas");reservasFim.addObject().put("reservaId",reserva1.toString()).putArray("pecas").addObject().put("pecaId",1).put("quantidade",1);reservasFim.addObject().put("reservaId",reserva2.toString()).putArray("pecas");
   try(var q=c.prepareStatement("INSERT INTO os_inbox_fechamento(mensagem_id,conteudo,resultado) VALUES (?,CAST(? AS jsonb),'RECONCILIAR')")){q.setObject(1,conclusao);q.setString(2,fim.toString());q.executeUpdate();}
   for(int i=1;i<=2;i++){UUID aprovacao=UUID.randomUUID(),eventoReserva=UUID.randomUUID(),reserva=i==1?reserva1:reserva2;int orcamento=i==1?2:3;
    try(var q=c.prepareStatement("INSERT INTO os_inbox_aprovacoes(mensagem_id,saga_id,os_id,conteudo) VALUES (?,?,?,'{}')")){q.setObject(1,aprovacao);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_orcamentos_aprovados(saga_id,os_id,orcamento_id,orcamento_versao,mensagem_id,itens) VALUES (?,?,?,?,?,'[{\"pecaId\":1,\"quantidade\":2}]')")){q.setObject(1,saga);q.setObject(2,os);q.setInt(3,orcamento);q.setInt(4,i);q.setObject(5,aprovacao);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_inbox_catalog(mensagem_id,saga_id,os_id,tipo,conteudo,resultado) VALUES (?,?,?,'PecasReservadas','{}','APLICADA')")){q.setObject(1,eventoReserva);q.setObject(2,saga);q.setObject(3,os);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_reservas_confirmadas(saga_id,os_id,orcamento_id,orcamento_versao,reserva_id,operacao_id,mensagem_id) VALUES (?,?,?,?,?,?,?)")){q.setObject(1,saga);q.setObject(2,os);q.setInt(3,orcamento);q.setInt(4,i);q.setObject(5,reserva);q.setObject(6,UUID.randomUUID());q.setObject(7,eventoReserva);q.executeUpdate();}
   }
  }
  var recuperacao=new RecuperacaoConclusaoPausaRepository(db);
  try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_inbox_fechamento SET conteudo=jsonb_set(conteudo,'{payload,reservas}',jsonb_build_array(jsonb_build_object('reservaId',?::text,'pecas','[]'::jsonb))) WHERE mensagem_id=?")){q.setString(1,UUID.randomUUID().toString());q.setObject(2,conclusao);q.executeUpdate();}
  assertThrows(IllegalStateException.class,()->recuperacao.recuperar(os,preparacao,responsavel,conclusao,"Coordenação conferida"));
  try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_inbox_fechamento SET conteudo=jsonb_set(conteudo,'{payload,reservas}',jsonb_build_array(jsonb_build_object('reservaId',?::text,'pecas',jsonb_build_array(jsonb_build_object('pecaId',1,'quantidade',1))),jsonb_build_object('reservaId',?::text,'pecas','[]'::jsonb))) WHERE mensagem_id=?")){q.setString(1,reserva1.toString());q.setString(2,reserva2.toString());q.setObject(3,conclusao);q.executeUpdate();}
  var abertura=new AberturaOsService(db,Duration.ofDays(7),(a,b,c)->true);
  try(var api=ApiLocalOs.iniciar(abertura,0,credenciais.autorizador(),null,null,new CancelamentoOsRepository(db))){
   var uri=java.net.URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+os+"/diagnostico-complementar/recuperar-conclusao");var http=java.net.http.HttpClient.newHttpClient();String corpo="{\"conclusaoId\":\""+conclusao+"\",\"motivo\":\"Coordenação conferida\"}";
   var req=java.net.http.HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",preparacao.toString()).header("Content-Type","application/json").POST(java.net.http.HttpRequest.BodyPublishers.ofString(corpo)).build();
   assertEquals(202,http.send(req,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,http.send(req,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode());
  }
  assertThrows(IllegalStateException.class,()->recuperacao.recuperar(os,preparacao,responsavel,conclusao,"Outro motivo"));
  UUID novaPausa;try(var c=db.getConnection();var q=c.prepareStatement("SELECT comando_id FROM os_preparacao_pausas_v2 WHERE preparacao_id=? AND execucao_id=? AND estado='PENDENTE'")){q.setObject(1,preparacao);q.setObject(2,exec1);try(var r=q.executeQuery()){assertTrue(r.next());novaPausa=r.getObject(1,UUID.class);}}
  var nova=json.deepCopy();nova.put("messageId",UUID.randomUUID().toString()).put("causationId",novaPausa.toString()).put("correlationId",preparacao.toString());repo.receber(nova);repo.receber(nova);
  UUID interrupcao;try(var c=db.getConnection();var q=c.prepareStatement("SELECT r.estado,p.estado,p.interrupcao_comando_id FROM os_preparacoes_recuperacao_v2 r JOIN os_preparacao_pausas_v2 p ON p.preparacao_id=r.operacao_id WHERE r.operacao_id=? AND p.execucao_id=?")){q.setObject(1,preparacao);q.setObject(2,exec1);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("INTERROMPENDO",r.getString(1));assertEquals("INTERRUPCAO_PENDENTE",r.getString(2));interrupcao=r.getObject(3,UUID.class);assertNotNull(interrupcao);}}
  var respostaInterrupcao=nova.deepCopy();respostaInterrupcao.put("messageId",UUID.randomUUID().toString()).put("type","ExecucaoInterrompida").put("causationId",interrupcao.toString());var interrupcoes=new InterrupcaoCancelamentoRepository(db);
  var respostaInvalida=respostaInterrupcao.deepCopy();respostaInvalida.put("messageId",UUID.randomUUID().toString()).put("correlationId",UUID.randomUUID().toString());interrupcoes.receber(respostaInvalida);
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT estado FROM os_preparacoes_recuperacao_v2 WHERE operacao_id=?")){q.setObject(1,preparacao);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("INTERROMPENDO",r.getString(1));}}
  interrupcoes.receber(respostaInterrupcao);interrupcoes.receber(respostaInterrupcao);
  var consulta=new ObjectMapper().readTree(repo.consultar(os)).path("preparacoesV2").get(0);assertEquals(preparacao.toString(),consulta.path("operacaoId").asText());assertEquals("APLICADA",consulta.path("estado").asText());assertEquals("INTERROMPIDA",consulta.path("execucoes").get(0).path("estado").asText());assertEquals("BAIXA_ESTOQUE",new ObjectMapper().readTree(repo.consultar(os)).path("etapa").asText());assertFalse(recuperacao.recuperar(os,preparacao,responsavel,conclusao,"Coordenação conferida"));
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_fechamento_reservas WHERE saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(2,r.getInt(1));}}
  // Outra preparação recebe uma confirmação e uma recusa: somente após ambas responde com retomada compensatória.
  UUID prep2=UUID.randomUUID(),comp2=UUID.randomUUID(),diag2=UUID.randomUUID(),pausaA=UUID.randomUUID(),pausaB=UUID.randomUUID(),execA=UUID.randomUUID(),execB=UUID.randomUUID();
  try(var c=db.getConnection()){
   try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload) VALUES (?,?,'SolicitarDiagnostico','{}')")){q.setObject(1,diag2);q.setObject(2,saga);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_diagnosticos_complementares(operacao_id,os_id,saga_id,responsavel_id,motivo,versao_orcamento,comando_id) VALUES (?,?,?,?,'revisão',3,?)")){q.setObject(1,comp2);q.setObject(2,os);q.setObject(3,saga);q.setObject(4,responsavel);q.setObject(5,diag2);q.executeUpdate();}
   try(var q=c.prepareStatement("INSERT INTO os_preparacoes_recuperacao_v2(operacao_id,saga_id,os_id,complemento_id,conclusao_id,responsavel_id,motivo,estado) VALUES (?,?,?,?,?,?,?,'PENDENTE')")){q.setObject(1,prep2);q.setObject(2,saga);q.setObject(3,os);q.setObject(4,comp2);q.setObject(5,conclusao);q.setObject(6,responsavel);q.setString(7,"revisão");q.executeUpdate();}
   for(var par:java.util.List.of(new UUID[]{pausaA,execA},new UUID[]{pausaB,execB})){
    try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,correlation_id) VALUES (?,?,'SolicitarPausa',jsonb_build_object('executionOperationId',?::text),?)")){q.setObject(1,par[0]);q.setObject(2,saga);q.setString(3,par[1].toString());q.setString(4,prep2.toString());q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_preparacao_pausas_v2(preparacao_id,execucao_id,comando_id,estado) VALUES (?,?,?,'PENDENTE')")){q.setObject(1,prep2);q.setObject(2,par[1]);q.setObject(3,par[0]);q.executeUpdate();}
   }
  }
  var eventoA=json.deepCopy();eventoA.put("messageId",UUID.randomUUID().toString()).put("causationId",pausaA.toString()).put("correlationId",prep2.toString());eventoA.with("payload").put("executionOperationId",execA.toString());repo.receber(eventoA);
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT estado FROM os_preparacoes_recuperacao_v2 WHERE operacao_id=?")){q.setObject(1,prep2);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("PENDENTE",r.getString(1));}}
  var eventoB=eventoA.deepCopy();eventoB.put("messageId",UUID.randomUUID().toString()).put("type","PausaRecusada").put("causationId",pausaB.toString());eventoB.with("payload").put("executionOperationId",execB.toString()).put("motivo","EXECUCAO_CONCLUIDA");repo.receber(eventoB);repo.receber(eventoB);
  UUID compensacao;try(var c=db.getConnection();var q=c.prepareStatement("SELECT r.estado,p.estado,p.retomada_comando_id FROM os_preparacoes_recuperacao_v2 r JOIN os_preparacao_pausas_v2 p ON p.preparacao_id=r.operacao_id WHERE r.operacao_id=? AND p.execucao_id=?")){q.setObject(1,prep2);q.setObject(2,execA);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("DIVERGENTE",r.getString(1));assertEquals("RETOMADA_PENDENTE",r.getString(2));compensacao=r.getObject(3,UUID.class);assertNotNull(compensacao);}}
  var retorno=eventoA.deepCopy();retorno.put("messageId",UUID.randomUUID().toString()).put("type","ExecucaoRetomada").put("causationId",compensacao.toString());retorno.with("payload").put("pauseCommandId",pausaA.toString());repo.receber(retorno);repo.receber(retorno);
  try(var c=db.getConnection();var q=c.prepareStatement("SELECT estado FROM os_preparacao_pausas_v2 WHERE preparacao_id=? AND execucao_id=?")){q.setObject(1,prep2);q.setObject(2,execA);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("RETOMADA",r.getString(1));}}
 }
}
