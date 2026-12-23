package br.com.dgcar.os;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.adapter.MigracoesOs;
import br.com.dgcar.os.adapter.PostgresSagaRepository;
import br.com.dgcar.os.adapter.RecebimentoDiagnosticoRepository;
import br.com.dgcar.os.application.IniciarDiagnosticoService;
import br.com.dgcar.os.application.RetentarPrecosService;
import com.rabbitmq.client.ConnectionFactory;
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
@EnabledIfSystemProperty(named="dgcar.catalog.jar",matches=".+")
class FluxoPrecosIntegracaoTest {
    @Container static final PostgreSQLContainer<?> bancoOs=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final PostgreSQLContainer<?> bancoCatalog=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine").withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
    @Test void consultaCatalogPorMensageriaESolicitaOrcamentoSomenteComPrecoCompleto()throws Exception {
        var osDb=fonte(bancoOs);var catalogDb=fonte(bancoCatalog);
        var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
        var jar=Path.of(System.getProperty("dgcar.catalog.jar")).toAbsolutePath();assertTrue(java.nio.file.Files.isRegularFile(jar));
        var java=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        var pb=new ProcessBuilder(java,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
        pb.environment().put("CATALOG_JDBC_URL",bancoCatalog.getJdbcUrl());pb.environment().put("CATALOG_DB_USER",bancoCatalog.getUsername());pb.environment().put("CATALOG_DB_PASSWORD",bancoCatalog.getPassword());
        pb.environment().put("CATALOG_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));
        pb.environment().put("CATALOG_OUTBOX_IDLE_MS","100");pb.environment().put("CATALOG_OUTBOX_RETRY_MS","100");
        var processo=pb.start();var falhas=new java.util.concurrent.ConcurrentLinkedQueue<Exception>();
        try(var conn=factory.newConnection();var canal=conn.createChannel()){
            canal.exchangeDeclare("dgcar.comandos.v1","topic",true);String fila=canal.queueDeclare().getQueue();canal.queueBind(fila,"dgcar.comandos.v1","billing.orcamento.solicitar.v2");
            aguardar(90,()->existeTabela(catalogDb,"catalog_consultas_precos"),"Catalog não iniciou");
            try(var c=catalogDb.getConnection();var q=c.createStatement()){
                q.execute("INSERT INTO catalog_itens(tipo,referencia_id,versao) VALUES ('PECA',1,1)");
                q.execute("INSERT INTO catalog_item_versoes(tipo,referencia_id,versao,descricao,preco_unitario,ativo) VALUES ('PECA',1,1,'Filtro',20.00,true)");
            }
            MigracoesOs.aplicar(osDb);UUID ok=preparar(osDb,1), ausente=preparar(osDb,2);
            try(var runtime=OsRuntime.iniciar(osDb,factory,100,100,1000,5000,falhas::add)){
                aguardar(90,()->"ORCAMENTO_SOLICITADO".equals(resultado(osDb,ok)),"Orçamento não foi solicitado");
                aguardar(90,()->"PRECO_INDISPONIVEL".equals(resultado(osDb,ausente)),"Ausência de preço não foi registrada");
                try(var c=osDb.getConnection();var q=c.prepareStatement("SELECT payload->'itens'->0->>'precoUnitario' FROM os_outbox WHERE saga_id=? AND tipo='SolicitarOrcamento'")){
                    q.setObject(1,ok);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(0,new java.math.BigDecimal("20").compareTo(new java.math.BigDecimal(r.getString(1))));}
                }
                try(var c=catalogDb.getConnection();var q=c.createStatement()){
                    q.execute("INSERT INTO catalog_itens(tipo,referencia_id,versao) VALUES ('PECA',2,1)");
                    q.execute("INSERT INTO catalog_item_versoes(tipo,referencia_id,versao,descricao,preco_unitario,ativo) VALUES ('PECA',2,1,'Correia',35.00,true)");
                }
                UUID osAusente;
                try(var c=osDb.getConnection();var q=c.prepareStatement("SELECT ordem_id FROM os_sagas WHERE id=?")){q.setObject(1,ausente);try(var r=q.executeQuery()){assertTrue(r.next());osAusente=r.getObject(1,UUID.class);}}
                UUID pedido=UUID.randomUUID();var retomar=new RetentarPrecosService(osDb);
                UUID consulta=retomar.solicitar(pedido,ausente,osAusente,"operador-1","Preço cadastrado");
                assertEquals(consulta,retomar.solicitar(pedido,ausente,osAusente,"operador-1","Preço cadastrado"));
                aguardar(90,()->"ORCAMENTO_SOLICITADO".equals(resultado(osDb,ausente)),"Retentativa não solicitou orçamento");
                try(var c=osDb.getConnection();var q=c.prepareStatement("SELECT payload->'itens'->0->>'precoUnitario' FROM os_outbox WHERE saga_id=? AND tipo='SolicitarOrcamento'")){
                    q.setObject(1,ausente);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(0,new java.math.BigDecimal("35").compareTo(new java.math.BigDecimal(r.getString(1))));assertFalse(r.next());}
                }
                assertTrue(processo.isAlive());assertTrue(runtime.ativo());
            }
        }finally{processo.destroy();if(!processo.waitFor(10,TimeUnit.SECONDS)){processo.destroyForcibly();processo.waitFor();}}
    }
    private static UUID preparar(PGSimpleDataSource db,long ref)throws Exception{
        UUID saga=UUID.randomUUID(),os=UUID.randomUUID(),msg=UUID.randomUUID(),diag=UUID.randomUUID();var repo=new PostgresSagaRepository(db);repo.criar(os,saga,Duration.ofDays(7), 1);new IniciarDiagnosticoService(repo).iniciar(UUID.randomUUID(),saga,os,"c");
        UUID causa,operacao;
        try(var c=db.getConnection();var q=c.prepareStatement("UPDATE os_outbox SET publicado_em=CURRENT_TIMESTAMP WHERE saga_id=? AND tipo='SolicitarDiagnostico' RETURNING id,(payload->>'operationId')::uuid")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());causa=r.getObject(1,UUID.class);operacao=r.getObject(2,UUID.class);}}
        String evento="""
          {"messageId":"%s","type":"DiagnosticoRegistrado","version":2,"occurredAt":"2026-01-01T00:00:00Z","correlationId":"c","causationId":"%s","sagaId":"%s","osId":"%s","payload":{"operationId":"%s","diagnosticoId":"%s","itens":[{"tipo":"PECA","referenciaId":%d,"quantidade":2}]}}
          """.formatted(msg,causa,saga,os,operacao,diag,ref);
        new RecebimentoDiagnosticoRepository(db).registrar(msg,saga,os,causa,operacao,evento);return saga;
    }
    private static PGSimpleDataSource fonte(PostgreSQLContainer<?> p){var d=new PGSimpleDataSource();d.setURL(p.getJdbcUrl());d.setUser(p.getUsername());d.setPassword(p.getPassword());return d;}
    private static boolean existeTabela(PGSimpleDataSource d,String t)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){q.setString(1,t);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}}
    private static String resultado(PGSimpleDataSource d,UUID saga)throws Exception{try(var c=d.getConnection();var q=c.prepareStatement("SELECT resultado FROM os_diagnosticos_recebidos WHERE saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){return r.next()?r.getString(1):"";}}}
    @FunctionalInterface interface Condicao{boolean conferir()throws Exception;}
    private static void aguardar(int segundos,Condicao c,String msg)throws Exception{long fim=System.nanoTime()+TimeUnit.SECONDS.toNanos(segundos);while(System.nanoTime()<fim){if(c.conferir())return;Thread.sleep(100);}fail(msg);}
}
