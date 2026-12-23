package br.com.dgcar.os;

import static org.junit.jupiter.api.Assertions.*;
import br.com.dgcar.os.adapter.PostgresSagaRepository;
import br.com.dgcar.os.application.AprovacaoOrcamentoService;
import com.rabbitmq.client.ConnectionFactory;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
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

/** Executado explicitamente com -Ddgcar.catalog.jar apontando para o JAR do Catalog. */
@Testcontainers
@EnabledIfSystemProperty(named="dgcar.catalog.jar", matches=".+")
class FluxoCatalogIntegracaoTest {
    @Container static final PostgreSQLContainer<?> bancoOs=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final PostgreSQLContainer<?> bancoCatalog=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine")
        .withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass")
        .withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));

    @Test void fluxosDeReservaFaltaEReentregaEntreServicos() throws Exception {
        var dsOs=fonte(bancoOs); var dsCatalog=fonte(bancoCatalog);
        var factory=new ConnectionFactory(); factory.setHost(rabbit.getHost()); factory.setPort(rabbit.getMappedPort(5672));
        factory.setUsername("testuser"); factory.setPassword("testpass");
        Path jar=Path.of(System.getProperty("dgcar.catalog.jar")).toAbsolutePath();
        assertTrue(java.nio.file.Files.isRegularFile(jar),"Gere o JAR atual do Catalog antes do teste");
        String executavel=Path.of(System.getProperty("java.home"),"bin",System.getProperty("os.name").startsWith("Windows")?"java.exe":"java").toString();
        var pb=new ProcessBuilder(executavel,"-jar",jar.toString()).redirectErrorStream(true).redirectOutput(ProcessBuilder.Redirect.DISCARD);
        pb.environment().put("CATALOG_JDBC_URL",bancoCatalog.getJdbcUrl()); pb.environment().put("CATALOG_DB_USER",bancoCatalog.getUsername());
        pb.environment().put("CATALOG_DB_PASSWORD",bancoCatalog.getPassword());
        pb.environment().put("CATALOG_RABBIT_URI","amqp://testuser:testpass@"+rabbit.getHost()+":"+rabbit.getMappedPort(5672));
        pb.environment().put("CATALOG_OUTBOX_IDLE_MS","100"); pb.environment().put("CATALOG_OUTBOX_RETRY_MS","100");
        Process catalog=pb.start();
        var falhas=new java.util.concurrent.ConcurrentLinkedQueue<Exception>();
        try (var os=OsRuntime.iniciar(dsOs,factory,100,100,1000,5000,falhas::add);
             var conn=factory.newConnection(); var canal=conn.createChannel()) {
            canal.exchangeDeclare("dgcar.comandos.v1","topic",true);
            String fila=canal.queueDeclare().getQueue(); canal.queueBind(fila,"dgcar.comandos.v1","execution.execucao.solicitar.v2");
            aguardar(90,()->existeTabela(dsCatalog,"catalog_pecas"),"Catalog não iniciou as migrations");
            aguardar(90,()->existeColuna(dsCatalog,"catalog_reposicoes","evento_id"),"Migration de reposição não foi concluída");
            assertTrue(catalog.isAlive(),"Processo Catalog encerrou durante inicialização");
            try(var c=dsCatalog.getConnection();var q=c.createStatement()) { q.execute("INSERT INTO catalog_pecas(id,quantidade_estoque) VALUES (1,2)"); }
            var repo=new PostgresSagaRepository(dsOs); var servico=new AprovacaoOrcamentoService(repo);
            UUID ordem=UUID.randomUUID(), saga=UUID.randomUUID(); preparar(repo,ordem,saga);
            repo.registrarOrcamentoEsperado(saga,ordem,100,1);
            assertTrue(servico.aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),saga,ordem,100,1,"teste-integracao",List.of(new AprovacaoOrcamentoService.Item(1,2)))));
            aguardar(90,()->"ACEITE_EXECUCAO".equals(etapa(dsOs,saga)),"Reserva não chegou à Saga");
            assertEquals(2,inteiro(dsCatalog,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));
            String comando;
            try(var c=dsOs.getConnection();var q=c.prepareStatement("""
                SELECT jsonb_build_object('messageId',b.id,'type',b.tipo,'version',b.versao,'occurredAt',b.criado_em,
                'correlationId',b.correlation_id,'causationId',b.causation_id,'sagaId',b.saga_id,'osId',s.ordem_id,'payload',b.payload)::text
                FROM os_outbox b JOIN os_sagas s ON s.id=b.saga_id WHERE b.saga_id=? AND b.tipo='SolicitarReservaPecas'
                """)) { q.setObject(1,saga); try(var r=q.executeQuery()){assertTrue(r.next()); comando=r.getString(1);} }
            canal.basicPublish("dgcar.comandos.v1","catalog.reserva.solicitar.v2",null,comando.getBytes(StandardCharsets.UTF_8));
            aguardar(30,()->filaVazia(canal,"catalog.reserva.comandos.v2"),"Reentrega não foi consumida");
            Thread.sleep(500); // Aguarda a confirmação da entrega já retirada da fila.
            assertEquals(1,inteiro(dsCatalog,"SELECT count(*) FROM catalog_tentativas_reserva"));
            assertEquals(2,inteiro(dsCatalog,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));
            UUID outraOs=UUID.randomUUID(), outraSaga=UUID.randomUUID(); preparar(repo,outraOs,outraSaga);
            repo.registrarOrcamentoEsperado(outraSaga,outraOs,101,1);
            servico.aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),outraSaga,outraOs,101,1,"teste-sem-estoque",List.of(new AprovacaoOrcamentoService.Item(1,1))));
            aguardar(90,()->"PECAS".equals(etapa(dsOs,outraSaga)),"Indisponibilidade não chegou à Saga");
            try(var c=dsOs.getConnection();var q=c.prepareStatement("SELECT o.status,s.vencimento_estoque IS NOT NULL FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id WHERE s.id=?")) {
                q.setObject(1,outraSaga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals("AGUARDANDO_PECAS",r.getString(1));assertTrue(r.getBoolean(2));}
            }
            assertEquals(2,inteiro(dsCatalog,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));
            assertEquals(1,inteiro(dsOs,"SELECT count(*) FROM os_outbox WHERE tipo='SolicitarExecucao'"));
            // O catálogo possui estoque inicial preparado pelo teste; a reposição usa o repositório real do JAR.
            try(var c=dsCatalog.getConnection();var q=c.createStatement()) {
                q.execute("INSERT INTO catalog_itens(tipo,referencia_id,versao) VALUES ('PECA',1,1)");
                q.execute("INSERT INTO catalog_item_versoes(tipo,referencia_id,versao,descricao,preco_unitario,ativo) VALUES ('PECA',1,1,'Peça',10.00,true)");
            }
            UUID reposicao=UUID.randomUUID();
            try(var loader=new java.net.URLClassLoader(new java.net.URL[]{jar.toUri().toURL()},getClass().getClassLoader())) {
                var classe=loader.loadClass("br.com.dgcar.catalog.adapter.ReposicaoEstoque");
                var cadastro=classe.getConstructor(javax.sql.DataSource.class).newInstance(dsCatalog);
                var repor=classe.getMethod("repor",long.class,UUID.class,int.class);
                repor.invoke(cadastro,1L,reposicao,1);repor.invoke(cadastro,1L,reposicao,1);
            }
            aguardar(90,()->"ACEITE_EXECUCAO".equals(etapa(dsOs,outraSaga)),"Reposição não retomou a reserva da Saga");
            assertEquals(3,inteiro(dsCatalog,"SELECT quantidade_reservada FROM catalog_pecas WHERE id=1"));
            assertEquals(3,inteiro(dsCatalog,"SELECT quantidade_estoque FROM catalog_pecas WHERE id=1"));
            assertEquals(1,inteiro(dsOs,"SELECT count(*) FROM os_retentativas_reposicao"));
            assertEquals(2,inteiro(dsOs,"SELECT count(*) FROM os_outbox WHERE tipo='SolicitarExecucao'"));
            // Catalog reconcilia a topologia a cada ciclo; pause-o para manter
            // a rota ausente até o OS registrar a falha de publicação.
            catalog.destroy(); if(!catalog.waitFor(10,TimeUnit.SECONDS)){catalog.destroyForcibly();catalog.waitFor();}
            canal.queueUnbind("catalog.reserva.comandos.v2","dgcar.comandos.v1","catalog.reserva.solicitar.v2");
            try {
                UUID osFalha=UUID.randomUUID(), sagaFalha=UUID.randomUUID(); preparar(repo,osFalha,sagaFalha);
                repo.registrarOrcamentoEsperado(sagaFalha,osFalha,102,1);
                servico.aprovar(new AprovacaoOrcamentoService.Aprovacao(UUID.randomUUID(),sagaFalha,osFalha,102,1,"teste-retentativa",List.of(new AprovacaoOrcamentoService.Item(1,1))));
                aguardar(30,()->falhas.stream().anyMatch(e -> e instanceof java.io.IOException && e.getMessage()!=null && e.getMessage().contains("devolvida")),"A falha de roteamento não foi observada");
                try(var c=dsOs.getConnection();var q=c.prepareStatement("SELECT publicado_em IS NULL FROM os_outbox WHERE saga_id=? AND tipo='SolicitarReservaPecas'")) {
                    q.setObject(1,sagaFalha);try(var r=q.executeQuery()){assertTrue(r.next());assertTrue(r.getBoolean(1));}
                }
                assertEquals("RESERVA",etapa(dsOs,sagaFalha));
                canal.queueBind("catalog.reserva.comandos.v2","dgcar.comandos.v1","catalog.reserva.solicitar.v2");
                catalog=pb.start();
                aguardar(90,()->"PECAS".equals(etapa(dsOs,sagaFalha)),"Comando pendente não foi retomado");
            } finally { canal.queueBind("catalog.reserva.comandos.v2","dgcar.comandos.v1","catalog.reserva.solicitar.v2"); }
            assertTrue(os.ativo()); assertTrue(catalog.isAlive());
        } finally { catalog.destroy(); if(!catalog.waitFor(10,TimeUnit.SECONDS)) {catalog.destroyForcibly();catalog.waitFor();} }
    }
    private static PGSimpleDataSource fonte(PostgreSQLContainer<?> b) { var ds=new PGSimpleDataSource();ds.setURL(b.getJdbcUrl());ds.setUser(b.getUsername());ds.setPassword(b.getPassword());return ds; }
    private static void preparar(PostgresSagaRepository repo,UUID os,UUID saga) throws Exception {
        repo.criar(os,saga,Duration.ofDays(7), 1);
        repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
        repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
    }
    private static boolean existeTabela(PGSimpleDataSource ds,String tabela) throws Exception {
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT to_regclass(?) IS NOT NULL")){q.setString(1,tabela);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}
    }
    private static boolean existeColuna(PGSimpleDataSource ds,String tabela,String coluna)throws Exception{
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='public' AND table_name=? AND column_name=?)")){q.setString(1,tabela);q.setString(2,coluna);try(var r=q.executeQuery()){r.next();return r.getBoolean(1);}}
    }
    private static String etapa(PGSimpleDataSource ds,UUID saga) throws Exception {
        try(var c=ds.getConnection();var q=c.prepareStatement("SELECT etapa FROM os_sagas WHERE id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){return r.next()?r.getString(1):"";}}
    }
    private static int inteiro(PGSimpleDataSource ds,String sql) throws Exception {try(var c=ds.getConnection();var q=c.createStatement();var r=q.executeQuery(sql)){r.next();return r.getInt(1);}}
    private static boolean filaVazia(com.rabbitmq.client.Channel canal,String nome) throws Exception {return canal.queueDeclarePassive(nome).getMessageCount()==0;}
    @FunctionalInterface interface Condicao {boolean verificar() throws Exception;}
    private static void aguardar(int segundos,Condicao condicao,String mensagem) throws Exception {
        long limite=System.nanoTime()+TimeUnit.SECONDS.toNanos(segundos); while(System.nanoTime()<limite){if(condicao.verificar()) return;Thread.sleep(100);} fail(mensagem);
    }
}
