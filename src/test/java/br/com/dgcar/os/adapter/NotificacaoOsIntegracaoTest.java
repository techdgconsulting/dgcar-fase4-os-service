package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.AberturaOsService;
import com.rabbitmq.client.ConnectionFactory;
import java.net.*;
import java.net.http.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
@EnabledIfSystemProperty(named="dgcar.notificacao.integracao",matches="true")
class NotificacaoOsIntegracaoTest {
 @Container static final PostgreSQLContainer<?> customer=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> os=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> notification=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @Test void aberturaRealEntregaNotificacaoUsandoContatoReal() throws Exception {
  String segredo="0123456789abcdefghijklmnopqrstuvwxyzABCDEFG";var cred=new CredenciaisTeste();var chave=cred.chavePublica();int porta;
  try(var s=new ServerSocket(0,1,InetAddress.getByName("127.0.0.1"))){porta=s.getLocalPort();}
  var customerPb=processo(System.getProperty("dgcar.customer.jar"));var ce=customerPb.environment();
  ce.put("CUSTOMER_JDBC_URL",customer.getJdbcUrl());ce.put("CUSTOMER_DB_USER",customer.getUsername());ce.put("CUSTOMER_DB_PASSWORD",customer.getPassword());ce.put("CUSTOMER_HTTP_LOCAL","true");ce.put("CUSTOMER_HTTP_PORT",Integer.toString(porta));ce.put("CUSTOMER_INTERNAL_TOKEN",segredo);
  ce.put("CUSTOMER_PUBLIC_KEY_FILE",chave.toString());ce.put("CUSTOMER_TOKEN_ISSUER",CredenciaisTeste.ISS);ce.put("CUSTOMER_TOKEN_AUDIENCE",CredenciaisTeste.AUD);ce.put("CUSTOMER_TOKEN_KEY_ID",CredenciaisTeste.KID);
  Process customerProc=customerPb.start();Process notificationProc=null;
  try(var smtp=new Smtp()){
   var http=HttpClient.newHttpClient();var uri=URI.create("http://127.0.0.1:"+porta+"/interno/v1/clientes/1/contato");
   aguardar(()->{try{return http.send(HttpRequest.newBuilder(uri).header("X-DGCar-Service-Token",segredo).GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode()==404;}catch(java.io.IOException e){return false;}},customerProc);
   try(var c=db(customer).getConnection();var s=c.createStatement()){
    s.execute("INSERT INTO customer_clientes(nome,email,status,versao) VALUES ('Cliente','real@example.com','ATIVO',1)");
    s.execute("INSERT INTO customer_veiculos(cliente_id,placa) VALUES (1,'ABC1234')");
    assertThrows(java.sql.SQLException.class,()->s.execute("INSERT INTO customer_clientes(nome,email,status,versao) VALUES ('Sem email',NULL,'ATIVO',1)"));
    assertThrows(java.sql.SQLException.class,()->s.execute("INSERT INTO customer_clientes(nome,email,status,versao) VALUES ('Email inválido','invalido','ATIVO',1)"));
   }
   var dbOs=db(os);MigracoesOs.aplicar(dbOs);
   var fac=new ConnectionFactory();fac.setHost(rabbit.getHost());fac.setPort(rabbit.getMappedPort(5672));fac.setUsername("testuser");fac.setPassword("testpass");
   var np=processo(System.getProperty("dgcar.notification.jar"));var ne=np.environment();
   ne.put("NOTIFICATION_JDBC_URL",notification.getJdbcUrl());ne.put("NOTIFICATION_DB_USER",notification.getUsername());ne.put("NOTIFICATION_DB_PASSWORD",notification.getPassword());
   ne.put("NOTIFICATION_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));ne.put("NOTIFICATION_SMTP_HOST","127.0.0.1");ne.put("NOTIFICATION_SMTP_PORT",Integer.toString(smtp.porta()));ne.put("NOTIFICATION_SMTP_FROM","oficina@example.com");ne.put("NOTIFICATION_SMTP_STARTTLS","false");ne.put("NOTIFICATION_CUSTOMER_PORT",Integer.toString(porta));ne.put("NOTIFICATION_CUSTOMER_TOKEN",segredo);ne.put("NOTIFICATION_IDLE_MS","50");ne.put("NOTIFICATION_STATUS_BASE_URL","https://oficina.example");
   notificationProc=np.start();final Process processoNotification=notificationProc;
   aguardar(()->{try(var c=fac.newConnection();var ch=c.createChannel()){ch.queueDeclarePassive("notification.enviar.comandos.v1");return true;}catch(Exception e){return false;}},processoNotification);
   String token=cred.token("ATENDENTE",java.time.Instant.now());var servico=new AberturaOsService(dbOs,Duration.ofDays(7),new ClienteCustomerLocal(porta));
   assertThrows(IllegalArgumentException.class,()->servico.abrir(UUID.randomUUID(),0,1,token));
   assertThrows(AberturaOsService.ClienteInvalido.class,()->servico.abrir(UUID.randomUUID(),999999,1,token));
   UUID requisicao=UUID.randomUUID();var abertura=servico.abrir(requisicao,1,1,token);
   assertFalse(servico.abrir(requisicao,1,1,token).criada());
   servico.iniciarDiagnostico(UUID.randomUUID(),abertura.osId(),UUID.randomUUID());
   assertTrue(new PublicadorOutboxRabbit(dbOs,fac,5000,true).publicarUm());
   aguardar(()->smtp.mensagem!=null,processoNotification);assertTrue(smtp.mensagem.contains("real@example.com"));assertTrue(smtp.mensagem.contains(abertura.numero()));assertTrue(smtp.mensagem.contains("RECEBIDA"));assertTrue(textoSmtp(smtp.mensagem).contains("https://oficina.example/v1/ordens/numero/"+abertura.numero()+"/status"));
   assertTrue(new PublicadorOutboxRabbit(dbOs,fac,5000,true).publicarUm());
   aguardar(()->smtp.quantidade>=2,processoNotification);assertTrue(smtp.mensagem.contains(abertura.numero()));assertTrue(smtp.mensagem.contains("EM_DIAGNOSTICO"));assertTrue(textoSmtp(smtp.mensagem).contains("https://oficina.example/v1/ordens/numero/"+abertura.numero()+"/status"));
   try(var c=db(notification).getConnection();var p=c.prepareStatement("SELECT corpo FROM notification_notificacoes WHERE os_id=? ORDER BY criada_em")){p.setObject(1,abertura.osId());try(var r=p.executeQuery()){int count=0;while(r.next()){String corpo=r.getString(1);assertTrue(corpo.contains("https://oficina.example/v1/ordens/numero/"+abertura.numero()+"/status"));count++;}assertEquals(2,count);}}
   try(var c=db(notification).getConnection();var p=c.prepareStatement("SELECT status FROM notification_solicitacoes_cliente WHERE os_id=?")){p.setObject(1,abertura.osId());try(var r=p.executeQuery()){assertTrue(r.next());assertEquals("ENCAMINHADA",r.getString(1));}}
   validarEntrega(dbOs,db(notification),fac,smtp,notificationProc,servico,cred);
   if(System.getProperty("dgcar.billing.jar")!=null)validarOrcamento(dbOs,abertura,fac,requisicao,smtp,processoNotification,servico,cred,chave);
  }finally{parar(notificationProc);parar(customerProc);java.nio.file.Files.deleteIfExists(chave);}
 }
 private static void validarEntrega(PGSimpleDataSource dbOs,PGSimpleDataSource dbNotification,ConnectionFactory fac,Smtp smtp,Process notificationProc,AberturaOsService servico,CredenciaisTeste cred)throws Exception{
  var token=cred.token("ATENDENTE",java.time.Instant.now());var ordem=servico.abrir(UUID.randomUUID(),1,1,token);int mensagensAntes=smtp.quantidade;
  try(var c=dbOs.getConnection()){
   try(var p=c.prepareStatement("UPDATE os_outbox SET publicado_em=clock_timestamp() WHERE publicado_em IS NULL")){p.executeUpdate();}
   try(var p=c.prepareStatement("UPDATE os_sagas SET etapa='AGUARDANDO_RETIRADA',versao=1 WHERE id=?")){p.setObject(1,ordem.sagaId());assertEquals(1,p.executeUpdate());}
   try(var p=c.prepareStatement("UPDATE os_ordens SET status='AGUARDANDO_RETIRADA' WHERE id=?")){p.setObject(1,ordem.osId());assertEquals(1,p.executeUpdate());}
   try(var p=c.prepareStatement("INSERT INTO os_historico(saga_id,versao,acao,status,etapa) VALUES (?,1,'PAGAMENTO_APROVADO','AGUARDANDO_RETIRADA','AGUARDANDO_RETIRADA')")){p.setObject(1,ordem.sagaId());p.executeUpdate();}
  }
  UUID operacao=UUID.randomUUID();
  try(var api=ApiLocalOs.iniciar(servico,0,cred.autorizador(),null,new EntregaOsRepository(dbOs))){
   var uri=URI.create("http://127.0.0.1:"+api.porta()+"/v1/ordens/"+ordem.osId()+"/entrega");
   var request=HttpRequest.newBuilder(uri).header("Authorization",token).header("Idempotency-Key",operacao.toString()).POST(HttpRequest.BodyPublishers.noBody()).build();var http=HttpClient.newHttpClient();
   assertEquals(201,http.send(request,HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,http.send(request,HttpResponse.BodyHandlers.discarding()).statusCode());
  }
  assertTrue(new PublicadorOutboxRabbit(dbOs,fac,5000,true).publicarUm());aguardar(()->smtp.quantidade>mensagensAntes,notificationProc);
  String assunto="Atualizacao da OS "+ordem.numero()+": ENTREGUE",assuntoOutbox="Atualização da OS: ENTREGUE",link="https://oficina.example/v1/ordens/numero/"+ordem.numero()+"/status";
  assertTrue(smtp.mensagens.stream().anyMatch(m->m.contains("real@example.com")&&textoSmtp(m).contains("entregue")&&textoSmtp(m).contains(ordem.numero())&&textoSmtp(m).contains(link)));
  try(var c=dbNotification.getConnection();var p=c.prepareStatement("SELECT n.status,n.destinatario,n.assunto,n.corpo,s.status FROM notification_notificacoes n JOIN notification_solicitacoes_cliente s ON s.notification_id=n.id WHERE n.os_id=? AND n.tipo='STATUS_OS' AND n.assunto=?")){
   p.setObject(1,ordem.osId());p.setString(2,assunto);try(var r=p.executeQuery()){assertTrue(r.next());assertEquals("ENVIADA",r.getString(1));assertEquals("real@example.com",r.getString(2));assertEquals(assunto,r.getString(3));assertTrue(r.getString(4).contains(link));assertEquals("ENCAMINHADA",r.getString(5));assertFalse(r.next());}
  }
  try(var c=dbOs.getConnection();var p=c.prepareStatement("SELECT o.status,s.etapa,e.encerrado_em,(SELECT count(*) FROM os_historico h WHERE h.saga_id=s.id AND h.acao='VEICULO_ENTREGUE'),(SELECT count(*) FROM os_outbox b WHERE b.saga_id=s.id AND b.tipo='SolicitarNotificacao' AND b.payload->>'assunto'=? ) FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id JOIN os_entregas e ON e.os_id=o.id WHERE o.id=?")){
   p.setString(1,assuntoOutbox);p.setObject(2,ordem.osId());try(var r=p.executeQuery()){assertTrue(r.next());assertEquals("ENTREGUE",r.getString(1));assertEquals("ENTREGUE",r.getString(2));assertNotNull(r.getTimestamp(3));assertEquals(1,r.getInt(4));assertEquals(1,r.getInt(5));}
  }
 }
 private static void validarOrcamento(PGSimpleDataSource dbOs,AberturaOsService.Resultado abertura,ConnectionFactory fac,UUID correlacao,Smtp smtp,Process notificationProc,AberturaOsService servico,CredenciaisTeste cred,Path chave)throws Exception{
  try(var bancoBilling=new PostgreSQLContainer<>("postgres:16-alpine")){
   bancoBilling.start();int porta;try(var socket=new ServerSocket(0,1,InetAddress.getByName("127.0.0.1"))){porta=socket.getLocalPort();}
   try(var apiOs=ApiLocalOs.iniciar(servico,0,cred.autorizador())){
   var pb=processo(System.getProperty("dgcar.billing.jar"));var env=pb.environment();env.put("BILLING_JDBC_URL",bancoBilling.getJdbcUrl());env.put("BILLING_DB_USER",bancoBilling.getUsername());env.put("BILLING_DB_PASSWORD",bancoBilling.getPassword());env.put("BILLING_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));env.put("BILLING_IDLE_MS","100");env.put("BILLING_HTTP_LOCAL","true");env.put("BILLING_HTTP_PORT",Integer.toString(porta));env.put("BILLING_PUBLIC_KEY_FILE",chave.toString());env.put("BILLING_TOKEN_ISSUER",CredenciaisTeste.ISS);env.put("BILLING_TOKEN_AUDIENCE",CredenciaisTeste.AUD);env.put("BILLING_TOKEN_KEY_ID",CredenciaisTeste.KID);env.put("BILLING_OS_BASE_URL","http://127.0.0.1:"+apiOs.porta());String origem="http://127.0.0.1:"+porta;env.put("BILLING_LINK_DECISAO_ORIGEM",origem);
   var billing=pb.start();try{
    var repo=new PostgresSagaRepository(dbOs);var cons=new ConsumidorBillingRabbit(fac,new br.com.dgcar.os.application.AprovacaoOrcamentoService(repo),repo,5000);
    try(var c=fac.newConnection();var ch=c.createChannel()){ConsumidorBillingRabbit.declarar(ch);}
    aguardar(()->{try(var c=fac.newConnection();var ch=c.createChannel()){ch.queueDeclarePassive("billing.orcamento.comandos.v2");return true;}catch(Exception e){return false;}},billing);
    try(var c=dbOs.getConnection();var p=c.prepareStatement("UPDATE os_outbox SET publicado_em=now() WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){p.setObject(1,abertura.sagaId());p.executeUpdate();}
    var pedido=new br.com.dgcar.os.application.SolicitacaoOrcamentoService.Diagnostico(UUID.randomUUID(),abertura.sagaId(),abertura.osId(),UUID.randomUUID(),1,correlacao.toString(),java.util.List.of(new br.com.dgcar.os.application.SolicitacaoOrcamentoService.Item(br.com.dgcar.os.application.SolicitacaoOrcamentoService.Tipo.PECA,1,"Filtro",1,new java.math.BigDecimal("20.00"))));
    assertTrue(new br.com.dgcar.os.application.SolicitacaoOrcamentoService(repo).solicitar(pedido));assertTrue(new PublicadorOutboxRabbit(dbOs,fac,5000).publicarUm());
    aguardar(cons::consumirUm,billing);assertTrue(new PublicadorOutboxRabbit(dbOs,fac,5000,true).publicarUm());assertTrue(new PublicadorOutboxRabbit(dbOs,fac,5000,true).publicarUm());
    aguardar(()->smtp.quantidade>=4,notificationProc);assertTrue(smtp.mensagem.contains("real@example.com"));
    assertTrue(smtp.mensagens.stream().map(NotificacaoOsIntegracaoTest::textoSmtp).anyMatch(m->m.contains(abertura.numero())&&m.contains("AGUARDANDO_APROVACAO")&&m.contains("https://oficina.example/v1/ordens/numero/"+abertura.numero()+"/status")));
    try(var c=dbOs.getConnection();var p=c.prepareStatement("SELECT resultado FROM os_inbox_orcamento_gerado WHERE saga_id=?")){p.setObject(1,abertura.sagaId());try(var r=p.executeQuery()){assertTrue(r.next());assertEquals("ENFILEIRADA",r.getString(1));}}
    long orcamento;try(var c=dbOs.getConnection();var p=c.prepareStatement("SELECT orcamento_esperado_id FROM os_sagas WHERE id=?")){p.setObject(1,abertura.sagaId());try(var r=p.executeQuery()){assertTrue(r.next());orcamento=r.getLong(1);assertTrue(orcamento>0);}}
    var http=HttpClient.newHttpClient();String token=cred.token("ATENDENTE",java.time.Instant.now());var notificar=HttpRequest.newBuilder(URI.create(origem+"/v1/orcamentos/"+orcamento+"/notificar-cliente")).header("Authorization",token).POST(HttpRequest.BodyPublishers.noBody()).build();assertEquals(202,http.send(notificar,HttpResponse.BodyHandlers.discarding()).statusCode());aguardar(()->smtp.quantidade>=5,notificationProc);assertTrue(smtp.mensagem.toLowerCase(java.util.Locale.ROOT).contains("content-type: text/plain"));assertFalse(smtp.mensagem.toLowerCase(java.util.Locale.ROOT).contains("<html"));
    String corpo;try(var c=db(notification).getConnection();var p=c.prepareStatement("SELECT corpo FROM notification_notificacoes WHERE os_id=? AND tipo='ORCAMENTO' AND corpo LIKE '%decisoes-cliente%'")){p.setObject(1,abertura.osId());try(var r=p.executeQuery()){assertTrue(r.next());corpo=r.getString(1);assertFalse(r.next());}}
    var padrao=java.util.regex.Pattern.compile(java.util.regex.Pattern.quote(origem)+"/api/orcamentos/decisoes-cliente/([A-Za-z0-9_-]{43})/(aprovar|recusar)");var matcher=padrao.matcher(corpo);String aprovar=null,recusar=null;while(matcher.find()){if("aprovar".equals(matcher.group(2)))aprovar=matcher.group();else recusar=matcher.group();}assertNotNull(aprovar);assertNotNull(recusar);assertFalse(corpo.toLowerCase(java.util.Locale.ROOT).contains("<html"));String recebido=textoSmtp(smtp.mensagem);assertTrue(recebido.contains(aprovar));assertTrue(recebido.contains(recusar));
    assertEquals(405,http.send(HttpRequest.newBuilder(URI.create(aprovar)).GET().build(),HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(200,http.send(HttpRequest.newBuilder(URI.create(aprovar)).POST(HttpRequest.BodyPublishers.noBody()).build(),HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(409,http.send(HttpRequest.newBuilder(URI.create(recusar)).POST(HttpRequest.BodyPublishers.noBody()).build(),HttpResponse.BodyHandlers.discarding()).statusCode());
    var segunda=servico.abrir(UUID.randomUUID(),1,1,token);servico.iniciarDiagnostico(UUID.randomUUID(),segunda.osId(),UUID.randomUUID());
    try(var c=dbOs.getConnection();var p=c.prepareStatement("UPDATE os_outbox SET publicado_em=now() WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){p.setObject(1,segunda.sagaId());p.executeUpdate();}
    var pedidoRecusa=new br.com.dgcar.os.application.SolicitacaoOrcamentoService.Diagnostico(UUID.randomUUID(),segunda.sagaId(),segunda.osId(),UUID.randomUUID(),1,UUID.randomUUID().toString(),java.util.List.of(new br.com.dgcar.os.application.SolicitacaoOrcamentoService.Item(br.com.dgcar.os.application.SolicitacaoOrcamentoService.Tipo.PECA,1,"Filtro",1,new java.math.BigDecimal("20.00"))));
    assertTrue(new br.com.dgcar.os.application.SolicitacaoOrcamentoService(repo).solicitar(pedidoRecusa));assertTrue(new PublicadorOutboxRabbit(dbOs,fac,5000).publicarUm());
    aguardar(()->{cons.consumirUm();try(var c=dbOs.getConnection();var p=c.prepareStatement("SELECT orcamento_esperado_id FROM os_sagas WHERE id=?")){p.setObject(1,segunda.sagaId());try(var r=p.executeQuery()){return r.next()&&r.getLong(1)>0;}}},billing);
    long segundoOrcamento;try(var c=dbOs.getConnection();var p=c.prepareStatement("SELECT orcamento_esperado_id FROM os_sagas WHERE id=?")){p.setObject(1,segunda.sagaId());try(var r=p.executeQuery()){assertTrue(r.next());segundoOrcamento=r.getLong(1);}}
    int anteriores=smtp.quantidade;var notificarRecusa=HttpRequest.newBuilder(URI.create(origem+"/v1/orcamentos/"+segundoOrcamento+"/notificar-cliente")).header("Authorization",token).POST(HttpRequest.BodyPublishers.noBody()).build();assertEquals(202,http.send(notificarRecusa,HttpResponse.BodyHandlers.discarding()).statusCode());aguardar(()->smtp.quantidade>anteriores,notificationProc);
    assertTrue(smtp.mensagem.toLowerCase(java.util.Locale.ROOT).contains("content-type: text/plain"));assertFalse(smtp.mensagem.toLowerCase(java.util.Locale.ROOT).contains("<html"));var segundoMatcher=padrao.matcher(textoSmtp(smtp.mensagem));String aprovarSegundo=null,recusarSegundo=null;while(segundoMatcher.find()){if("aprovar".equals(segundoMatcher.group(2)))aprovarSegundo=segundoMatcher.group();else recusarSegundo=segundoMatcher.group();}assertNotNull(aprovarSegundo);assertNotNull(recusarSegundo);
    assertEquals(200,http.send(HttpRequest.newBuilder(URI.create(recusarSegundo)).POST(HttpRequest.BodyPublishers.noBody()).build(),HttpResponse.BodyHandlers.discarding()).statusCode());assertEquals(409,http.send(HttpRequest.newBuilder(URI.create(aprovarSegundo)).POST(HttpRequest.BodyPublishers.noBody()).build(),HttpResponse.BodyHandlers.discarding()).statusCode());
    aguardar(()->{cons.consumirUm();try(var c=dbOs.getConnection();var p=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){p.setObject(1,segunda.sagaId());try(var r=p.executeQuery()){return r.next()&&"DECISAO_OPERACIONAL".equals(r.getString(1));}}},billing);
    try(var c=dbOs.getConnection();var p=c.prepareStatement("SELECT status FROM os_ordens WHERE id=?")){p.setObject(1,segunda.osId());try(var r=p.executeQuery()){assertTrue(r.next());assertEquals("AGUARDANDO_APROVACAO",r.getString(1));}}
    try(var c=dbOs.getConnection();var p=c.prepareStatement("SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo IN ('SolicitarReservaPecas','SolicitarExecucao')")){p.setObject(1,segunda.sagaId());try(var r=p.executeQuery()){assertTrue(r.next());assertEquals(0,r.getInt(1));}}
   }finally{parar(billing);}
   }
  }
 }
 private static ProcessBuilder processo(String jar){assertNotNull(jar);assertTrue(java.nio.file.Files.isRegularFile(Path.of(jar)));String java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();return new ProcessBuilder(java,"-jar",Path.of(jar).toAbsolutePath().toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);}
 private static PGSimpleDataSource db(PostgreSQLContainer<?> p){var d=new PGSimpleDataSource();d.setURL(p.getJdbcUrl());d.setUser(p.getUsername());d.setPassword(p.getPassword());return d;}
 private static void parar(Process p)throws Exception{if(p!=null){p.destroy();if(!p.waitFor(10,TimeUnit.SECONDS)){p.destroyForcibly();p.waitFor();}}}
 private static String textoSmtp(String mensagem){int separador=mensagem.indexOf("\n\n");if(separador<0)throw new IllegalArgumentException("Mensagem MIME inválida");String headers=mensagem.substring(0,separador).toLowerCase(java.util.Locale.ROOT),corpo=mensagem.substring(separador+2);if(headers.contains("content-transfer-encoding: base64"))return new String(java.util.Base64.getMimeDecoder().decode(corpo),StandardCharsets.UTF_8);if(!headers.contains("content-transfer-encoding: quoted-printable"))return corpo;var bytes=new java.io.ByteArrayOutputStream();for(int i=0;i<corpo.length();i++){char c=corpo.charAt(i);if(c=='='&&i+1<corpo.length()&&corpo.charAt(i+1)=='\n'){i++;continue;}if(c=='='&&i+2<corpo.length()){int a=Character.digit(corpo.charAt(i+1),16),b=Character.digit(corpo.charAt(i+2),16);if(a>=0&&b>=0){bytes.write(a*16+b);i+=2;continue;}}bytes.write((byte)c);}return bytes.toString(StandardCharsets.UTF_8);}
 @FunctionalInterface interface Condicao{boolean verificar()throws Exception;}
 private static void aguardar(Condicao condicao,Process processo)throws Exception{long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(60);while(System.nanoTime()<fim){assertTrue(processo.isAlive(),"Processo encerrou antes da conclusão");if(condicao.verificar())return;Thread.sleep(100);}fail("Tempo limite de integração excedido");}
 private static final class Smtp implements AutoCloseable{
  final ServerSocket server;final Thread worker;final java.util.List<String> mensagens=new java.util.concurrent.CopyOnWriteArrayList<>();volatile String mensagem;volatile int quantidade;
  Smtp()throws Exception{server=new ServerSocket(0,10,InetAddress.getByName("127.0.0.1"));worker=new Thread(this::executar);worker.setDaemon(true);worker.start();}
  int porta(){return server.getLocalPort();}
  void executar(){while(!server.isClosed())try(var socket=server.accept()){
   socket.setSoTimeout(5000);var in=new java.io.BufferedReader(new java.io.InputStreamReader(socket.getInputStream(),StandardCharsets.UTF_8));var out=new java.io.PrintWriter(socket.getOutputStream(),true,StandardCharsets.UTF_8);responder(out,"220 localhost SMTP");String linha;
   while((linha=in.readLine())!=null){String cmd=linha.toUpperCase(java.util.Locale.ROOT);if(cmd.equals("DATA")){responder(out,"354 envie");var corpo=new StringBuilder();while((linha=in.readLine())!=null&&!linha.equals("."))corpo.append(linha).append('\n');mensagem=corpo.toString();mensagens.add(mensagem);quantidade++;responder(out,"250 aceita");}else if(cmd.equals("QUIT")){responder(out,"221 fim");break;}else responder(out,"250 OK");}
  }catch(java.io.IOException e){if(!server.isClosed())throw new IllegalStateException(e);}}
  static void responder(java.io.PrintWriter out,String texto){out.print(texto+"\r\n");out.flush();}
  public void close()throws Exception{server.close();worker.join(5000);}
 }
}
