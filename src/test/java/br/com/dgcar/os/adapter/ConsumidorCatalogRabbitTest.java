package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import com.rabbitmq.client.ConnectionFactory;
import java.nio.charset.StandardCharsets;
import java.time.*;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class ConsumidorCatalogRabbitTest {
    @Container static final PostgreSQLContainer<?> postgres=new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit=new GenericContainer<>("rabbitmq:3.13-alpine")
        .withEnv("RABBITMQ_DEFAULT_USER","testuser").withEnv("RABBITMQ_DEFAULT_PASS","testpass").withExposedPorts(5672)
        .waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n",1));
    @Test void processaReservaIndisponibilidadeDuplicidadeEFalhaAtomica() throws Exception {
        var ds=new PGSimpleDataSource(); ds.setURL(postgres.getJdbcUrl()); ds.setUser(postgres.getUsername()); ds.setPassword(postgres.getPassword());
        MigracoesOs.aplicar(ds); var repo=new PostgresSagaRepository(ds);
        var factory=new ConnectionFactory(); factory.setHost(rabbit.getHost()); factory.setPort(rabbit.getMappedPort(5672)); factory.setUsername("testuser"); factory.setPassword("testpass");
        var agora=Instant.parse("2026-01-01T12:00:00Z");
        var consumidor=new ConsumidorCatalogRabbit(factory,new RespostaCatalogRepository(ds),Clock.fixed(agora,ZoneOffset.UTC),5000);
        UUID os=UUID.randomUUID(), saga=UUID.randomUUID(), tentativa=UUID.randomUUID(), evento=UUID.randomUUID(), reserva=UUID.randomUUID();
        preparar(repo,os,saga,tentativa);
        try(var conexao=factory.newConnection(); var canal=conexao.createChannel()) {
            ConsumidorCatalogRabbit.declarar(canal);
            String mensagem=evento(evento,saga,os,tentativa,reserva,"PecasReservadas");
            try(var c=ds.getConnection(); var q=c.createStatement()) { q.execute("ALTER TABLE os_outbox ADD CONSTRAINT teste_erro CHECK (tipo <> 'SolicitarExecucao')"); }
            enviar(canal,mensagem); assertThrows(java.sql.SQLException.class,consumidor::consumirUm);
            assertEquals(0,contar(ds,"os_inbox_catalog"));
            assertEquals(0,contar(ds,"os_reservas_confirmadas"));
            try(var c=ds.getConnection(); var q=c.createStatement()) { q.execute("ALTER TABLE os_outbox DROP CONSTRAINT teste_erro"); }
            assertTrue(consumidor.consumirUm()); enviar(canal,mensagem); assertTrue(consumidor.consumirUm());
            assertEquals(1,contar(ds,"os_inbox_catalog")); assertEquals(2,contar(ds,"os_outbox"));
            try(var c=ds.getConnection();var q=c.prepareStatement("SELECT reserva_id,operacao_id,orcamento_id FROM os_reservas_confirmadas WHERE saga_id=?")){q.setObject(1,saga);try(var r=q.executeQuery()){assertTrue(r.next());assertEquals(reserva,r.getObject(1,UUID.class));assertEquals(tentativa,r.getObject(2,UUID.class));assertEquals(100,r.getLong(3));assertFalse(r.next());}}
            try(var c=ds.getConnection(); var q=c.createStatement(); var r=q.executeQuery("SELECT s.etapa,b.payload->>'reservaId' FROM os_sagas s JOIN os_outbox b ON b.saga_id=s.id WHERE b.tipo='SolicitarExecucao'")) {
                assertTrue(r.next()); assertEquals("ACEITE_EXECUCAO",r.getString(1)); assertEquals(reserva.toString(),r.getString(2));
            }
            enviar(canal,evento(UUID.randomUUID(),saga,os,UUID.randomUUID(),UUID.randomUUID(),"PecasReservadas"));
            assertTrue(consumidor.consumirUm());
            try(var c=ds.getConnection(); var q=c.createStatement(); var r=q.executeQuery("SELECT count(*) FROM os_inbox_catalog WHERE resultado='RECONCILIAR'")) { assertTrue(r.next()); assertEquals(1,r.getInt(1)); }
            UUID os2=UUID.randomUUID(), saga2=UUID.randomUUID(), op2=UUID.randomUUID(); preparar(repo,os2,saga2,op2);
            enviar(canal,evento(UUID.randomUUID(),saga2,os2,op2,null,"EstoqueInsuficiente")); assertTrue(consumidor.consumirUm());
            try(var c=ds.getConnection(); var q=c.prepareStatement("SELECT o.status,s.vencimento_estoque FROM os_ordens o JOIN os_sagas s ON s.ordem_id=o.id WHERE o.id=?")) {
                q.setObject(1,os2); try(var r=q.executeQuery()) { assertTrue(r.next()); assertEquals("AGUARDANDO_PECAS",r.getString(1)); assertEquals(agora.plus(Duration.ofDays(7)),r.getTimestamp(2).toInstant()); }
            }
            enviar(canal,"{}"); assertTrue(consumidor.consumirUm()); assertNotNull(canal.basicGet(ConsumidorCatalogRabbit.FALHAS,true));
        }
    }
    private static void preparar(PostgresSagaRepository repo,UUID os,UUID saga,UUID tentativa) throws Exception {
        repo.criar(os,saga,Duration.ofDays(7), 1);
        repo.executar(saga,"DIAGNOSTICO",s->{s.iniciarDiagnostico();return new PostgresSagaRepository.Resultado(true,null);});
        repo.executar(saga,"APROVACAO",s->{s.solicitarAprovacao();return new PostgresSagaRepository.Resultado(true,null);});
        repo.executar(saga,"RESERVA",s->{s.aprovarComPecas(tentativa);return new PostgresSagaRepository.Resultado(true,
            new PostgresSagaRepository.Mensagem(UUID.randomUUID(),"SolicitarReservaPecas",2,"dgcar.comandos.v1","catalog.reserva.solicitar.v2","correlacao",null,
                "{\"operationId\":\""+tentativa+"\",\"orcamentoId\":100,\"orcamentoVersao\":1}"));});
    }
    private static String evento(UUID id,UUID saga,UUID os,UUID op,UUID reserva,String tipo) {
        return """
            {"messageId":"%s","type":"%s","version":2,"occurredAt":"2026-01-01T00:00:00Z",
             "correlationId":"correlacao","sagaId":"%s","osId":"%s",
             "payload":{"operationId":"%s","reservaId":%s,"orcamentoId":100,"orcamentoVersao":1}}
            """.formatted(id,tipo,saga,os,op,reserva==null?"null":"\""+reserva+"\"");
    }
    private static void enviar(com.rabbitmq.client.Channel canal,String texto) throws Exception {
        canal.basicPublish(ConsumidorCatalogRabbit.EXCHANGE,ConsumidorCatalogRabbit.ROTA,null,texto.getBytes(StandardCharsets.UTF_8));
    }
    private static int contar(PGSimpleDataSource ds,String tabela) throws Exception {
        try(var c=ds.getConnection(); var q=c.createStatement(); var r=q.executeQuery("SELECT count(*) FROM "+tabela)) { assertTrue(r.next()); return r.getInt(1); }
    }
}
