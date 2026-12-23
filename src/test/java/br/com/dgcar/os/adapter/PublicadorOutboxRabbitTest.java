package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import com.rabbitmq.client.ConnectionFactory;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class PublicadorOutboxRabbitTest {
    @Container static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit = new GenericContainer<>("rabbitmq:3.13-alpine")
        .withEnv("RABBITMQ_DEFAULT_USER", "testuser").withEnv("RABBITMQ_DEFAULT_PASS", "testpass")
        .withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n", 1));

    @org.junit.jupiter.api.BeforeEach void limparDados() throws Exception {
        var ds=new PGSimpleDataSource();ds.setURL(postgres.getJdbcUrl());ds.setUser(postgres.getUsername());ds.setPassword(postgres.getPassword());MigracoesOs.aplicar(ds);
        try(var c=ds.getConnection();var s=c.createStatement()){s.execute("TRUNCATE os_ordens CASCADE");}
    }

    @Test void semRotaPermanecePendenteAteConfirmacao() throws Exception {
        var ds = new PGSimpleDataSource(); ds.setURL(postgres.getJdbcUrl()); ds.setUser(postgres.getUsername()); ds.setPassword(postgres.getPassword());
        MigracoesOs.aplicar(ds); var repo = new PostgresSagaRepository(ds);
        UUID saga=UUID.randomUUID(), ordem=UUID.randomUUID(), mensagem=UUID.randomUUID();
        repo.criar(ordem, saga, Duration.ofDays(7), 1);
        repo.executar(saga,"DIAGNOSTICO",s -> { s.iniciarDiagnostico(); return new PostgresSagaRepository.Resultado(true,
            new PostgresSagaRepository.Mensagem(mensagem,"SolicitarDiagnostico",2,"dgcar.comandos.v1","execution.diagnostico.v1","correlacao",null,"{\"operationId\":\"123\"}")); });
        var factory = new ConnectionFactory(); factory.setHost(rabbit.getHost()); factory.setPort(rabbit.getMappedPort(5672));
        factory.setUsername("testuser"); factory.setPassword("testpass");
        try (var conexao=factory.newConnection(); var canal=conexao.createChannel()) {
            canal.exchangeDeclare("dgcar.comandos.v1","topic",true);
            var publicador = new PublicadorOutboxRabbit(ds,factory,5000);
            assertThrows(java.io.IOException.class, publicador::publicarUm);
            try (var c=ds.getConnection(); var q=c.createStatement(); var r=q.executeQuery("SELECT publicado_em FROM os_outbox")) {
                assertTrue(r.next()); assertNull(r.getTimestamp(1));
            }
            var fila=canal.queueDeclare().getQueue(); canal.queueBind(fila,"dgcar.comandos.v1","execution.diagnostico.v1");
            assertTrue(publicador.publicarUm()); var recebido=canal.basicGet(fila,true); assertNotNull(recebido);
            String corpo=new String(recebido.getBody(),StandardCharsets.UTF_8);
            assertTrue(corpo.contains(saga.toString())); assertTrue(corpo.contains(ordem.toString()));
            assertTrue(corpo.contains(mensagem.toString())); assertTrue(corpo.contains("correlacao"));
            assertTrue(corpo.contains("\"version\": 2"));
            assertEquals(2, recebido.getProps().getDeliveryMode()); assertEquals(mensagem.toString(), recebido.getProps().getMessageId());
            assertFalse(publicador.publicarUm());
        }
    }
    @Test void aberturaPublicaNotificacaoSemBloquearDiagnostico() throws Exception {
        var ds=new PGSimpleDataSource();ds.setURL(postgres.getJdbcUrl());ds.setUser(postgres.getUsername());ds.setPassword(postgres.getPassword());MigracoesOs.aplicar(ds);
        var service=new AberturaOsService(ds,Duration.ofDays(7),(cliente,veiculo,auth)->true);UUID chave=UUID.randomUUID();
        var abertura=service.abrir(chave,123,456);assertFalse(service.abrir(chave,123,456).criada());service.iniciarDiagnostico(UUID.randomUUID(),abertura.osId(),UUID.randomUUID());
        var factory=new ConnectionFactory();factory.setHost(rabbit.getHost());factory.setPort(rabbit.getMappedPort(5672));factory.setUsername("testuser");factory.setPassword("testpass");
        try(var conexao=factory.newConnection();var canal=conexao.createChannel()){
            canal.exchangeDeclare("dgcar.comandos.v1","topic",true);
            var diagnostico=canal.queueDeclare().getQueue();canal.queueBind(diagnostico,"dgcar.comandos.v1","execution.diagnostico.solicitar.v2");
            var notificacoes=new PublicadorOutboxRabbit(ds,factory,5000,true);var saga=new PublicadorOutboxRabbit(ds,factory,5000);
            assertThrows(java.io.IOException.class,notificacoes::publicarUm);
            assertTrue(saga.publicarUm());assertNotNull(canal.basicGet(diagnostico,true));
            var fila=canal.queueDeclare().getQueue();canal.queueBind(fila,"dgcar.comandos.v1","notification.enviar.v1");
            assertTrue(notificacoes.publicarUm());var recebido=canal.basicGet(fila,true);assertNotNull(recebido);
            var envelope=new ObjectMapper().readTree(recebido.getBody());assertEquals("SolicitarNotificacao",envelope.path("type").asText());assertEquals(2,envelope.path("version").asInt());
            assertEquals(abertura.osId().toString(),envelope.path("osId").asText());assertEquals(chave.toString(),envelope.path("correlationId").asText());
            assertEquals(123,envelope.path("payload").path("clienteId").asLong());assertEquals("STATUS_OS",envelope.path("payload").path("tipo").asText());assertFalse(envelope.path("payload").has("destinatario"));
            assertTrue(envelope.path("payload").path("corpo").asText().contains("RECEBIDA"));
            assertTrue(notificacoes.publicarUm());var segundo=canal.basicGet(fila,true);assertNotNull(segundo);
            var diagnosticoEnvelope=new ObjectMapper().readTree(segundo.getBody());assertTrue(diagnosticoEnvelope.path("payload").path("corpo").asText().contains("EM_DIAGNOSTICO"));
            assertNotEquals(envelope.path("payload").path("notificationId").asText(),diagnosticoEnvelope.path("payload").path("notificationId").asText());
            assertFalse(notificacoes.publicarUm());assertFalse(saga.publicarUm());
        }
        try(var c=ds.getConnection();var p=c.prepareStatement("SELECT count(*) FROM os_outbox WHERE saga_id=? AND tipo='SolicitarNotificacao'")){p.setObject(1,abertura.sagaId());try(var r=p.executeQuery()){assertTrue(r.next());assertEquals(2,r.getInt(1));}}
    }
    @Test void falhaAoRegistrarNotificacaoReverteTodaAbertura() throws Exception {
        var ds=new PGSimpleDataSource();ds.setURL(postgres.getJdbcUrl());ds.setUser(postgres.getUsername());ds.setPassword(postgres.getPassword());MigracoesOs.aplicar(ds);
        var service=new AberturaOsService(ds,Duration.ofDays(7),(cliente,veiculo,auth)->true);var chave=UUID.randomUUID();
        try(var c=ds.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox ADD CONSTRAINT falha_notificacao_teste CHECK (tipo <> 'SolicitarNotificacao')");}
        try {assertThrows(java.sql.SQLException.class,()->service.abrir(chave,789,987));
            try(var c=ds.getConnection();var p=c.prepareStatement("SELECT count(*) FROM os_aberturas WHERE requisicao_id=?")){p.setObject(1,chave);try(var r=p.executeQuery()){assertTrue(r.next());assertEquals(0,r.getInt(1));}}
        }finally{try(var c=ds.getConnection();var s=c.createStatement()){s.execute("ALTER TABLE os_outbox DROP CONSTRAINT falha_notificacao_teste");}}
        assertTrue(service.abrir(chave,789,987).criada());
    }
}
