package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.ConnectionFactory;
import java.math.BigDecimal;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import static org.junit.jupiter.api.Assertions.*;

/** OS real por adaptadores, Billing e emulador em processos separados. */
@Testcontainers @EnabledIfSystemProperty(named="dgcar.billing.jar",matches=".+") class FluxoPagamentoSagaIntegracaoTest {
 @Container static final PostgreSQLContainer<?> osDb=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> billingDb=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @TempDir Path temp;
 @Test void recusaENovaTentativaAprovadaAtualizamSaga()throws Exception{
  Path jar=Path.of(System.getProperty("dgcar.billing.jar")).toAbsolutePath();Path emulator=Path.of(System.getProperty("dgcar.emulator.script","../dgcar-fase4-payment-emulator/emulator.py")).toAbsolutePath().normalize();assertTrue(Files.isRegularFile(jar));assertTrue(Files.isRegularFile(emulator));
  var os=source(osDb);var billing=source(billingDb);MigracoesOs.aplicar(os);var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
  int billingPort=freePort(),emulatorPort=freePort(),billingApiPort=freePort();var cred=new CredenciaisTeste();String operadorToken=cred.token("ATENDENTE",java.time.Instant.now());String secret="s".repeat(32),providerToken="p".repeat(32),internalToken="t".repeat(32);
  String python=System.getenv().getOrDefault("PAYMENT_PYTHON",System.getProperty("os.name").toLowerCase().contains("win")?"python":"python3");
  var ep=new ProcessBuilder(python,"-u",emulator.toString()).redirectErrorStream(true).redirectOutput(temp.resolve("emulator.log").toFile());ep.environment().put("PAYMENT_API_TOKEN",providerToken);ep.environment().put("PAYMENT_WEBHOOK_SECRET",secret);ep.environment().put("PAYMENT_WEBHOOK_URL","http://127.0.0.1:"+billingPort+"/interno/v1/webhooks/pagamentos");ep.environment().put("PAYMENT_PORT",Integer.toString(emulatorPort));ep.environment().put("PAYMENT_DB",temp.resolve("payments.sqlite3").toString());ep.environment().put("PAYMENT_BIND","127.0.0.1");
  String javaExe=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();var bp=new ProcessBuilder(javaExe,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(temp.resolve("billing.log").toFile());
  bp.environment().put("BILLING_JDBC_URL",billingDb.getJdbcUrl());bp.environment().put("BILLING_DB_USER",billingDb.getUsername());bp.environment().put("BILLING_DB_PASSWORD",billingDb.getPassword());bp.environment().put("BILLING_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));bp.environment().put("BILLING_PAGAMENTOS_SIMULADOS_LOCAL","true");bp.environment().put("BILLING_PAGAMENTOS_HTTP_PORT",Integer.toString(billingPort));bp.environment().put("BILLING_PAGAMENTOS_TOKEN",internalToken);bp.environment().put("BILLING_WEBHOOK_SECRET",secret);bp.environment().put("BILLING_EMULATOR_URL","http://127.0.0.1:"+emulatorPort+"/v1/payments");bp.environment().put("BILLING_EMULATOR_TOKEN",providerToken);bp.environment().put("BILLING_IDLE_MS","100");bp.environment().put("BILLING_RETRY_MS","100");
  bp.environment().put("BILLING_HTTP_LOCAL","true");bp.environment().put("BILLING_HTTP_PORT",Integer.toString(billingApiPort));bp.environment().put("BILLING_PUBLIC_KEY_FILE",cred.chavePublica().toString());bp.environment().put("BILLING_TOKEN_ISSUER",CredenciaisTeste.ISS);bp.environment().put("BILLING_TOKEN_AUDIENCE",CredenciaisTeste.AUD);bp.environment().put("BILLING_TOKEN_KEY_ID",CredenciaisTeste.KID);
  Process emulatorProcess=ep.start(),billingProcess=null;
  try(var connection=factory.newConnection();var channel=connection.createChannel()){
   ConsumidorFechamentoRabbit.declarar(channel);billingProcess=bp.start();await(60,()->table(billing,"billing_outbox_resultado_pagamento"),"Billing não iniciou");await(60,()->{try(var c=factory.newConnection();var ch=c.createChannel()){ch.queueDeclarePassive("billing.pagamento.comandos.v1");return true;}catch(java.io.IOException ex){return false;}},"Billing não declarou fila de pagamento");
   UUID osId=UUID.randomUUID(),saga=UUID.randomUUID(),charge=UUID.randomUUID(),chargeEvent=UUID.randomUUID(),chargeCommand=UUID.randomUUID(),conclusion=UUID.randomUUID(),billingCommand=UUID.randomUUID(),chargeOperation=UUID.randomUUID();new PostgresSagaRepository(os).criar(osId,saga,Duration.ofDays(7), 1);
   try(var c=billing.getConnection()){
    try(var q=c.prepareStatement("INSERT INTO billing_cobrancas_consolidadas(id,operacao_id,os_id,saga_id,correlation_id,conteudo,valor,status,apuracao) VALUES (?,?,?,?,'corr','{}',42.50,'APURADA','{}')")){q.setObject(1,charge);q.setObject(2,chargeOperation);q.setObject(3,osId);q.setObject(4,saga);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO billing_inbox_cobrancas_consolidadas(mensagem_id,conteudo,cobranca_id) VALUES (?,'{}',?)")){q.setObject(1,billingCommand);q.setObject(2,charge);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO billing_outbox_cobranca_consolidada(id,cobranca_id,causation_id,publicado_em) VALUES (?,?,?,now())")){q.setObject(1,chargeEvent);q.setObject(2,charge);q.setObject(3,billingCommand);q.executeUpdate();}
   }
   try(var c=os.getConnection()){
    try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_COBRANCA' WHERE id=?")){q.setObject(1,osId);q.executeUpdate();}
    try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='COBRANCA' WHERE id=?")){q.setObject(1,saga);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_inbox_fechamento(mensagem_id,conteudo,resultado) VALUES (?,'{}','APLICADA')")){q.setObject(1,conclusion);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_outbox(id,saga_id,tipo,payload,exchange,routing_key,correlation_id,versao,publicado_em) VALUES (?,?,'SolicitarCobranca',jsonb_build_object('operationId',?::text),'dgcar.comandos.v1','billing.cobranca.solicitar.v3','corr',3,now())")){q.setObject(1,chargeCommand);q.setObject(2,saga);q.setString(3,chargeOperation.toString());q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_fechamentos_multiplos(saga_id,os_id,conclusao_id,correlation_id,etapa,comando_ativo) VALUES (?,?,?,'corr','COBRANCA',?)")){q.setObject(1,saga);q.setObject(2,osId);q.setObject(3,conclusion);q.setObject(4,chargeCommand);q.executeUpdate();}
   }
   var json=new ObjectMapper();var chargeResult=json.createObjectNode().put("messageId",chargeEvent.toString()).put("type","CobrancaApurada").put("sagaId",saga.toString()).put("osId",osId.toString()).put("causationId",chargeCommand.toString()).put("correlationId","corr");chargeResult.putObject("payload").put("operationId",chargeOperation.toString()).put("cobrancaId",charge.toString()).put("valor",new BigDecimal("42.50"));new ResultadoCobrancaRepository(os).receber(chargeResult);
   var repo=new PagamentoSagaRepository(os);var publisher=new PublicadorOutboxRabbit(os,factory,5000);var consumer=new ConsumidorFechamentoRabbit(factory,new FechamentoRepository(os),5000);
   UUID first=UUID.randomUUID();assertTrue(repo.solicitar(osId,first,"rejected","PIX"));assertTrue(publisher.publicarUm());await(60,()->{consumer.consumirUm();return "RECUSADO".equals(attempt(os,first));},"Recusa não retornou à Saga");assertEquals("AGUARDANDO_PAGAMENTO",status(os,osId));assertEquals(0,notificacoes(os,saga));
   UUID second=UUID.randomUUID();assertTrue(repo.solicitar(osId,second,"approved","CARTAO_CREDITO"));assertTrue(publisher.publicarUm());await(60,()->{consumer.consumirUm();return "APROVADO".equals(attempt(os,second));},"Aprovação não retornou à Saga");assertEquals("AGUARDANDO_RETIRADA",status(os,osId));assertEquals(1,notificacoes(os,saga));
   try(var c=billing.getConnection();var q=c.prepareStatement("SELECT metodo_pagamento FROM billing_pagamentos_simulados WHERE operacao_id=?")){q.setObject(1,first);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("PIX",r.getString(1));}q.setObject(1,second);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("CARTAO_CREDITO",r.getString(1));}}
   UUID osCancelada=UUID.randomUUID(),sagaCancelada=UUID.randomUUID(),cancelamento=UUID.randomUUID(),responsavel=UUID.randomUUID(),decisao=UUID.randomUUID();new PostgresSagaRepository(os).criar(osCancelada,sagaCancelada,Duration.ofDays(7),1);
   try(var c=os.getConnection()){
    try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_PECAS' WHERE id=?")){q.setObject(1,osCancelada);q.executeUpdate();}
    try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='DECISAO_FINANCEIRA_CANCELAMENTO' WHERE id=?")){q.setObject(1,sagaCancelada);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_cancelamentos(operacao_id,os_id,saga_id,responsavel_id,motivo,estado,cancelado_em) VALUES (?,?,?,?,'teste','AGUARDANDO_DECISAO_FINANCEIRA',NULL)")){q.setObject(1,cancelamento);q.setObject(2,osCancelada);q.setObject(3,sagaCancelada);q.setObject(4,responsavel);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_revisao_conciliacoes(operacao_id,cancelamento_id,responsavel_id,motivo) VALUES (?,?,?,'teste')")){q.setObject(1,UUID.randomUUID());q.setObject(2,cancelamento);q.setObject(3,responsavel);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_revisao_reservas(cancelamento_id,reserva_id,itens,estado) VALUES (?,?,'[]','LIBERADA')")){q.setObject(1,cancelamento);q.setObject(2,UUID.randomUUID());q.executeUpdate();}
   }
   assertTrue(new DecisaoFinanceiraCancelamentoRepository(os).registrar(osCancelada,decisao,responsavel,"COBRAR","Valor acordado",new BigDecimal("123.45")));assertTrue(publisher.publicarUm());
   await(60,()->{consumer.consumirUm();return "AGUARDANDO_PAGAMENTO".equals(status(os,osCancelada));},"Cobrança manual não retornou à Saga");
   try(var c=billing.getConnection();var q=c.prepareStatement("SELECT valor FROM billing_cobrancas_consolidadas WHERE os_id=? AND status='APURADA'")){q.setObject(1,osCancelada);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(0,new BigDecimal("123.45").compareTo(r.getBigDecimal(1)));}}
   UUID recusada=UUID.randomUUID();assertTrue(repo.solicitar(osCancelada,recusada,"rejected"));assertTrue(publisher.publicarUm());await(60,()->{consumer.consumirUm();return "RECUSADO".equals(attempt(os,recusada));},"Recusa do cancelamento não retornou");assertEquals("AGUARDANDO_PAGAMENTO",status(os,osCancelada));
   UUID paga=UUID.randomUUID();assertTrue(repo.solicitar(osCancelada,paga,"approved"));assertTrue(publisher.publicarUm());await(60,()->{consumer.consumirUm();return "APROVADO".equals(attempt(os,paga));},"Pagamento do cancelamento não retornou");assertEquals("CANCELADA",status(os,osCancelada));assertEquals(0,notificacoes(os,sagaCancelada));
   try(var c=os.getConnection();var q=c.prepareStatement("SELECT estado,(SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao' AND payload->>'assunto'='Atualização da OS: CANCELADA') FROM os_cancelamentos WHERE operacao_id=?")){q.setObject(1,sagaCancelada);q.setObject(2,cancelamento);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("CONCLUIDA",r.getString(1));assertEquals(1,r.getInt(2));}}
   UUID osRec=UUID.randomUUID(),sagaRec=UUID.randomUUID(),cancelRec=UUID.randomUUID(),decisaoRec=UUID.randomUUID(),opRec=UUID.randomUUID(),operador=cred.autorizador().operadorId(java.util.List.of(operadorToken));new PostgresSagaRepository(os).criar(osRec,sagaRec,Duration.ofDays(7),1);
   try(var c=os.getConnection()){
    try(var q=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_PECAS' WHERE id=?")){q.setObject(1,osRec);q.executeUpdate();}
    try(var q=c.prepareStatement("UPDATE os_sagas SET etapa='DECISAO_FINANCEIRA_CANCELAMENTO' WHERE id=?")){q.setObject(1,sagaRec);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_cancelamentos(operacao_id,os_id,saga_id,responsavel_id,motivo,estado,cancelado_em) VALUES (?,?,?,?,'teste','AGUARDANDO_DECISAO_FINANCEIRA',NULL)")){q.setObject(1,cancelRec);q.setObject(2,osRec);q.setObject(3,sagaRec);q.setObject(4,operador);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_revisao_conciliacoes(operacao_id,cancelamento_id,responsavel_id,motivo) VALUES (?,?,?,'teste')")){q.setObject(1,UUID.randomUUID());q.setObject(2,cancelRec);q.setObject(3,operador);q.executeUpdate();}
    try(var q=c.prepareStatement("INSERT INTO os_revisao_reservas(cancelamento_id,reserva_id,itens,estado) VALUES (?,?,'[]','LIBERADA')")){q.setObject(1,cancelRec);q.setObject(2,UUID.randomUUID());q.executeUpdate();}
   }
   assertTrue(new DecisaoFinanceiraCancelamentoRepository(os).registrar(osRec,decisaoRec,operador,"COBRAR","Recuperar evento",new BigDecimal("81.23")));assertTrue(publisher.publicarUm());await(60,()->{try(var c=billing.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM billing_cobrancas_consolidadas WHERE operacao_id=?)")){q.setObject(1,decisaoRec);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}},"Billing não registrou cobrança para recuperação");
   var abertura=new br.com.dgcar.os.application.AberturaOsService(os,Duration.ofDays(7),(cliente,veiculo,autorizacao)->true);try(var api=ApiLocalOs.iniciar(abertura,0,cred.autorizador(),repo,null,new CancelamentoOsRepository(os),billingApiPort)){var uri=java.net.URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+osRec+"/cancelamento/recuperacao-cobranca");var req=java.net.http.HttpRequest.newBuilder(uri).header("Authorization",operadorToken).header("Content-Type","application/json").header("Idempotency-Key",opRec.toString()).POST(java.net.http.HttpRequest.BodyPublishers.ofString("{\"motivo\":\"Conferido no Billing\"}")).build();var http=java.net.http.HttpClient.newHttpClient();assertEquals(201,http.send(req,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,http.send(req,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode());}
   assertEquals("AGUARDANDO_PAGAMENTO",status(os,osRec));await(60,()->{consumer.consumirUm();try(var c=os.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_inbox_resultado_cobranca WHERE conteudo->>'osId'=? AND resultado='APLICADA'")){q.setString(1,osRec.toString());try(var r=q.executeQuery()){r.next();return r.getInt(1)==1;}}},"Evento original não permaneceu idempotente");
   UUID pagamentoRec=UUID.randomUUID();assertTrue(repo.solicitar(osRec,pagamentoRec,"approved"));assertTrue(publisher.publicarUm());await(60,()->{consumer.consumirUm();return "APROVADO".equals(attempt(os,pagamentoRec));},"Pagamento após recuperação não retornou");assertEquals("CANCELADA",status(os,osRec));
   assertTrue(billingProcess.isAlive());assertTrue(emulatorProcess.isAlive());
  }finally{if(billingProcess!=null)stop(billingProcess);stop(emulatorProcess);}
 }
 private static PGSimpleDataSource source(PostgreSQLContainer<?> p){var db=new PGSimpleDataSource();db.setURL(p.getJdbcUrl());db.setUser(p.getUsername());db.setPassword(p.getPassword());return db;}
 private static int freePort()throws Exception{try(var s=new ServerSocket(0)){return s.getLocalPort();}}
 private static boolean table(PGSimpleDataSource db,String name)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){q.setString(1,name);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
 private static String status(PGSimpleDataSource db,UUID id)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT status FROM os_ordens WHERE id=?")){q.setObject(1,id);try(var r=q.executeQuery()){return r.next()?r.getString(1):null;}}}
 private static int notificacoes(PGSimpleDataSource db,UUID saga)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao' AND payload->>'assunto' LIKE '%AGUARDANDO_RETIRADA%'")){q.setObject(1,saga);try(var r=q.executeQuery()){r.next();return r.getInt(1);}}}
 private static String attempt(PGSimpleDataSource db,UUID id)throws Exception{try(var c=db.getConnection();var q=c.prepareStatement("SELECT status FROM os_tentativas_pagamento WHERE operacao_id=?")){q.setObject(1,id);try(var r=q.executeQuery()){return r.next()?r.getString(1):null;}}}
 private static void stop(Process p)throws Exception{p.destroy();if(!p.waitFor(5,TimeUnit.SECONDS)){p.destroyForcibly();p.waitFor();}}
 private static void await(int seconds,Checked condition,String error)throws Exception{long end=System.nanoTime()+TimeUnit.SECONDS.toNanos(seconds);while(System.nanoTime()<end){if(condition.get())return;Thread.sleep(200);}fail(error);}
 @FunctionalInterface interface Checked{boolean get()throws Exception;}
}
