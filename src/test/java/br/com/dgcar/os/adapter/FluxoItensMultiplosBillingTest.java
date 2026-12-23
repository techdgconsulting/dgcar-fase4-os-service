package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.rabbitmq.client.ConnectionFactory;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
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

@Testcontainers @EnabledIfSystemProperty(named="dgcar.itens.billing",matches="true")
class FluxoItensMultiplosBillingTest {
 @Container static final PostgreSQLContainer<?> osDb=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final PostgreSQLContainer<?> billingDb=new PostgreSQLContainer<>("postgres:16-alpine");
 @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
 @Test void osEnviaLinhasParaBillingQueAgregaReserva(@TempDir Path dir)throws Exception{
  String jar=System.getProperty("dgcar.billing.jar");assertNotNull(jar);Path arquivo=Path.of(jar).toAbsolutePath();assertTrue(Files.isRegularFile(arquivo));
  var f=new ConnectionFactory();f.setHost(rabbit.getHost());f.setPort(rabbit.getMappedPort(5672));f.setUsername("testuser");f.setPassword("testpass");
  var pb=new ProcessBuilder(Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString(),"-jar",arquivo.toString()).redirectErrorStream(true).redirectOutput(dir.resolve("billing.log").toFile());
  var env=pb.environment();env.keySet().removeIf(k->k.toUpperCase(java.util.Locale.ROOT).startsWith("BILLING_"));env.put("BILLING_JDBC_URL",billingDb.getJdbcUrl());env.put("BILLING_DB_USER",billingDb.getUsername());env.put("BILLING_DB_PASSWORD",billingDb.getPassword());env.put("BILLING_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));env.put("BILLING_IDLE_MS","100");
  Process processo=pb.start();try{
   var db=fonte(osDb);MigracoesOs.aplicar(db);var service=new AberturaOsService(db,Duration.ofDays(7),(c,v,a)->true);var os=service.abrir(UUID.randomUUID(),1,2,null,null,null,List.of());service.iniciarDiagnostico(UUID.randomUUID(),os.osId(),UUID.randomUUID());var ref=List.of(new AberturaOsService.ItemInicial("PECA",8,2));
   assertTrue(service.adicionarItensDiagnostico(UUID.randomUUID(),os.osId(),ref,l->precos(l,"10")));assertTrue(service.adicionarItensDiagnostico(UUID.randomUUID(),os.osId(),ref,l->precos(l,"20")));
   UUID causa,operacao;try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='SolicitarDiagnostico'")){q.setObject(1,os.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
   UUID msg=UUID.randomUUID(),diag=UUID.randomUUID();String diagnostico="{\"correlationId\":\"c\",\"payload\":{\"operationId\":\""+operacao+"\",\"diagnosticoId\":\""+diag+"\",\"itens\":[{\"tipo\":\"PECA\",\"referenciaId\":8,\"quantidade\":3}]}}";new RecebimentoDiagnosticoRepository(db).registrar(msg,os.sagaId(),os.osId(),causa,operacao,diagnostico);
   UUID consulta,consultaOp;try(var c=db.getConnection();var q=c.prepareStatement("SELECT id,(payload->>'operationId')::uuid FROM os_outbox WHERE saga_id=? AND tipo='ConsultarPrecos'")){q.setObject(1,os.sagaId());try(var r=q.executeQuery()){assertTrue(r.next());consulta=r.getObject(1,UUID.class);consultaOp=r.getObject(2,UUID.class);}}
   String resposta="""
     {"messageId":"%s","sagaId":"%s","osId":"%s","causationId":"%s","correlationId":"c","payload":{"operationId":"%s","diagnosticoId":"%s","completo":true,"itens":[{"tipo":"PECA","referenciaId":8,"quantidade":3,"descricao":"Filtro","precoUnitario":30,"versaoCatalogo":3}],"indisponiveis":[]}}
     """.formatted(UUID.randomUUID(),os.sagaId(),os.osId(),consulta,consultaOp,diag);new RespostaPrecosRepository(db).receber(new ObjectMapper().readTree(resposta));
   try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_outbox SET publicado_em=CURRENT_TIMESTAMP WHERE saga_id=? AND tipo IN ('SolicitarDiagnostico','ConsultarPrecos')")){q.setObject(1,os.sagaId());assertEquals(2,q.executeUpdate());}
   try(var conexao=f.newConnection();var canal=conexao.createChannel()){
    ConsumidorBillingRabbit.declarar(canal);long prazo=System.nanoTime()+TimeUnit.SECONDS.toNanos(45);boolean pronto=false;
    while(System.nanoTime()<prazo&&!pronto){String log=Files.readString(dir.resolve("billing.log"));assertTrue(processo.isAlive(),log);pronto=log.contains("Billing: publicador e consumidor iniciados");if(!pronto)Thread.sleep(200);}
    assertTrue(pronto,"Billing não iniciou");assertTrue(new PublicadorOutboxRabbit(db,f,5000).publicarUm());
   }
   var b=fonte(billingDb);long limite=System.nanoTime()+TimeUnit.SECONDS.toNanos(25);boolean recebido=false;while(System.nanoTime()<limite&&!recebido){try(var c=b.getConnection();var q=c.prepareStatement("SELECT count(*),sum(i.quantidade*i.preco_unitario) FROM billing_orcamento_itens i JOIN billing_orcamentos o ON o.id=i.orcamento_id WHERE o.os_id=?")){q.setObject(1,os.osId());try(var r=q.executeQuery()){r.next();if(r.getInt(1)==2){assertEquals(0,new BigDecimal("40.00").compareTo(r.getBigDecimal(2)));recebido=true;}}}if(!recebido)Thread.sleep(200);}assertTrue(recebido,"Billing não registrou as linhas");
   try(var c=f.newConnection();var canal=c.createChannel()){com.rabbitmq.client.GetResponse entrega=null;limite=System.nanoTime()+TimeUnit.SECONDS.toNanos(20);while(entrega==null&&System.nanoTime()<limite){entrega=canal.basicGet(ConsumidorBillingRabbit.FILA,true);if(entrega==null)Thread.sleep(200);}assertNotNull(entrega);var itens=new ObjectMapper().readTree(entrega.getBody()).path("payload").path("itens");assertEquals(1,itens.size());assertEquals(3,itens.get(0).path("quantidade").asInt());}
  }finally{processo.destroy();if(!processo.waitFor(10,TimeUnit.SECONDS)){processo.destroyForcibly();processo.waitFor();}}
 }
 private static List<AberturaOsService.PrecoInicial> precos(List<AberturaOsService.ItemInicial> itens,String valor){return itens.stream().map(i->new AberturaOsService.PrecoInicial(i.tipo(),i.referenciaId(),i.quantidade(),"Filtro",new BigDecimal(valor),1)).toList();}
 private static PGSimpleDataSource fonte(PostgreSQLContainer<?> db){var ds=new PGSimpleDataSource();ds.setURL(db.getJdbcUrl());ds.setUser(db.getUsername());ds.setPassword(db.getPassword());return ds;}
}
