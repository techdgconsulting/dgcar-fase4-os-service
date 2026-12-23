package br.com.dgcar.os;

import static org.junit.jupiter.api.Assertions.*;

import com.rabbitmq.client.ConnectionFactory;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class OsRuntimeTest {
    @Container static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");
    @Container static final GenericContainer<?> rabbit = new GenericContainer<>("rabbitmq:3.13-alpine")
        .withEnv("RABBITMQ_DEFAULT_USER", "testuser").withEnv("RABBITMQ_DEFAULT_PASS", "testpass")
        .withExposedPorts(5672).waitingFor(Wait.forLogMessage(".*Server startup complete.*\\n", 1));

    @Test void iniciaEEncerraProcessadoresComBancoEMensageria() throws Exception {
        var db = new PGSimpleDataSource(); db.setURL(postgres.getJdbcUrl()); db.setUser(postgres.getUsername()); db.setPassword(postgres.getPassword());
        var factory = new ConnectionFactory(); factory.setHost(rabbit.getHost()); factory.setPort(rabbit.getMappedPort(5672));
        factory.setUsername("testuser"); factory.setPassword("testpass");
        var runtime = OsRuntime.iniciar(db, factory, 50, 50, 100, 5000, e -> {});
        try {
            assertTrue(runtime.ativo());
            try (var connection = db.getConnection(); var query = connection.createStatement();
                 var result = query.executeQuery("SELECT to_regclass('public.os_outbox') IS NOT NULL")) {
                assertTrue(result.next()); assertTrue(result.getBoolean(1));
            }
            try (var connection = factory.newConnection(); var channel = connection.createChannel()) {
                assertNotNull(channel.exchangeDeclarePassive("dgcar.comandos.v1"));
            }
            try (var health = HealthServer.iniciar(0, runtime::ativo, db, factory)) {
                assertEquals(200, status(health, "/live"));
                assertEquals(200, status(health, "/ready"));
                var dbAusente = new PGSimpleDataSource(); dbAusente.setURL("jdbc:postgresql://127.0.0.1:1/test"); dbAusente.setConnectTimeout(2);
                try (var semBanco = HealthServer.iniciar(0, runtime::ativo, dbAusente, factory)) {
                    assertEquals(200, status(semBanco, "/live")); assertEquals(503, status(semBanco, "/ready"));
                }
                var brokerAusente = new ConnectionFactory(); brokerAusente.setHost("127.0.0.1"); brokerAusente.setPort(1); brokerAusente.setConnectionTimeout(2000);
                try (var semBroker = HealthServer.iniciar(0, runtime::ativo, db, brokerAusente)) {
                    assertEquals(200, status(semBroker, "/live")); assertEquals(503, status(semBroker, "/ready"));
                }
            }
        } finally { runtime.close(); }
        assertFalse(runtime.ativo());
    }

    private static int status(HealthServer servidor,String caminho)throws Exception {
        var req=java.net.http.HttpRequest.newBuilder(java.net.URI.create("http://127.0.0.1:"+servidor.porta()+caminho)).GET().build();
        return java.net.http.HttpClient.newHttpClient().send(req,java.net.http.HttpResponse.BodyHandlers.discarding()).statusCode();
    }

    @Test void validaParametrosDeInicializacao() {
        assertEquals("valor", OsApplication.obrigatoria(Map.of("A", "valor"), "A"));
        assertThrows(IllegalArgumentException.class, () -> OsApplication.obrigatoria(Map.of("A", " "), "A"));
        assertThrows(IllegalArgumentException.class, () -> OsApplication.obrigatoria(Map.of(), "A"));
        assertEquals(42, OsApplication.numero(Map.of(), "A", 42));
        assertEquals(15, OsApplication.numero(Map.of("A", "15"), "A", 42));
        assertThrows(IllegalArgumentException.class, () -> OsApplication.numero(Map.of("A", "0"), "A", 42));
        assertThrows(NumberFormatException.class, () -> OsApplication.numero(Map.of("A", "inválido"), "A", 42));
    }

    @Test void iniciaProcessoEValidaConfiguracao(@org.junit.jupiter.api.io.TempDir java.nio.file.Path dir) throws Exception {
        var cmd = new java.util.ArrayList<String>();
        cmd.add(java.nio.file.Path.of(System.getProperty("java.home"), "bin", System.getProperty("os.name").startsWith("Windows") ? "java.exe" : "java").toString());
        java.lang.management.ManagementFactory.getRuntimeMXBean().getInputArguments().stream().filter(a -> a.startsWith("-javaagent:") && a.contains("jacoco")).findFirst()
            .ifPresent(a -> cmd.add(a.substring(0, a.indexOf('=')) + "=destfile=" + java.nio.file.Path.of("target", "jacoco-processo.exec").toAbsolutePath() + ",append=true"));
        cmd.add("-cp"); cmd.add(System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"))); cmd.add(OsProcessoCobertura.class.getName());
        var saida = dir.resolve("os.log"); var pb = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(saida.toFile());
        pb.environment().keySet().removeIf(k -> k.startsWith("OS_"));
        pb.environment().put("OS_JDBC_URL", postgres.getJdbcUrl()); pb.environment().put("OS_DB_USER", postgres.getUsername()); pb.environment().put("OS_DB_PASSWORD", postgres.getPassword());
        pb.environment().put("OS_RABBIT_URI", "amqp://testuser:testpass@" + rabbit.getHost() + ":" + rabbit.getMappedPort(5672));
        var p = pb.start(); try { assertTrue(p.waitFor(90, java.util.concurrent.TimeUnit.SECONDS)); assertEquals(0, p.exitValue(), new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1)); assertTrue(new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1).contains("OS: processadores de outbox e respostas iniciados")); } finally { if (p.isAlive()) p.destroyForcibly(); }
        pb.environment().remove("OS_JDBC_URL"); p = pb.start(); try { assertTrue(p.waitFor(30, java.util.concurrent.TimeUnit.SECONDS)); assertEquals(1, p.exitValue()); assertTrue(new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1).contains("iniciar o OS Service")); } finally { if (p.isAlive()) p.destroyForcibly(); }
        var gerador = java.security.KeyPairGenerator.getInstance("RSA"); gerador.initialize(2048); var par = gerador.generateKeyPair();
        var pem = dir.resolve("public.pem"); java.nio.file.Files.writeString(pem, "-----BEGIN PUBLIC KEY-----\n" + java.util.Base64.getMimeEncoder(64, new byte[]{'\n'}).encodeToString(par.getPublic().getEncoded()) + "\n-----END PUBLIC KEY-----\n");
        int porta; try (var socket = new java.net.ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))) { porta = socket.getLocalPort(); }
        pb.environment().put("OS_JDBC_URL", postgres.getJdbcUrl()); pb.environment().put("OS_HTTP_LOCAL", "true"); pb.environment().put("OS_HTTP_PORT", Integer.toString(porta));
        pb.environment().put("OS_CUSTOMER_ABERTURAS_TOKEN", "teste_aberturas_customer_1234567890");
        pb.environment().put("OS_PUBLIC_KEY_FILE", pem.toString()); pb.environment().put("OS_TOKEN_ISSUER", "identity"); pb.environment().put("OS_TOKEN_AUDIENCE", "oficina"); pb.environment().put("OS_TOKEN_KEY_ID", "chave-1");
        p = pb.start(); try { assertTrue(p.waitFor(90, java.util.concurrent.TimeUnit.SECONDS)); assertEquals(0, p.exitValue(), new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1)); assertTrue(new String(java.nio.file.Files.readAllBytes(saida),java.nio.charset.StandardCharsets.ISO_8859_1).contains("API local OS iniciada em 127.0.0.1:" + porta)); } finally { if (p.isAlive()) p.destroyForcibly(); }
    }
}

class OsProcessoCobertura {
    public static void main(String[] args) { OsApplication.main(args); System.exit(0); }
}
