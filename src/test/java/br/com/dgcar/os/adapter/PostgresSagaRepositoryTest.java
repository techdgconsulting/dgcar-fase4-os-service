package br.com.dgcar.os.adapter;

import static org.junit.jupiter.api.Assertions.*;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.ds.PGSimpleDataSource;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
class PostgresSagaRepositoryTest {
    @Container static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");
    private final PGSimpleDataSource ds = new PGSimpleDataSource();
    private PostgresSagaRepository repo;
    private UUID saga;
    @BeforeEach void preparar() throws Exception {
        ds.setURL(postgres.getJdbcUrl()); ds.setUser(postgres.getUsername()); ds.setPassword(postgres.getPassword());
        try (var c = ds.getConnection(); var s = c.createStatement()) {
            s.execute("DROP SCHEMA public CASCADE");s.execute("CREATE SCHEMA public");
        }
        MigracoesOs.aplicar(ds); MigracoesOs.aplicar(ds);
        repo = new PostgresSagaRepository(ds); saga = UUID.randomUUID();
        repo.criar(UUID.randomUUID(), saga, Duration.ofDays(7), 1);
    }
    @Test void restauraEstadoEGravaHistoricoEOutbox() throws Exception {
        repo.executar(saga, "DIAGNOSTICO", s -> { s.iniciarDiagnostico(); return new PostgresSagaRepository.Resultado(true, null); });
        repo.executar(saga, "APROVACAO", s -> { s.solicitarAprovacao(); return new PostgresSagaRepository.Resultado(true, null); });
        UUID tentativa = UUID.randomUUID();
        repo.executar(saga, "RESERVA", s -> { s.aprovarComPecas(tentativa); return new PostgresSagaRepository.Resultado(true,
            new PostgresSagaRepository.Mensagem(UUID.randomUUID(), "SolicitarReservaPecas", 2, "dgcar.comandos.v1", "catalog.reserva.solicitar.v1", "correlacao", null, "{\"teste\":true}")); });
        Instant instante = Instant.parse("2026-01-01T12:00:00Z");
        assertTrue(repo.executar(saga, "SEM_ESTOQUE", s -> new PostgresSagaRepository.Resultado(s.estoqueInsuficiente(tentativa, instante), null)));
        assertFalse(repo.executar(saga, "DUPLICADA", s -> new PostgresSagaRepository.Resultado(s.estoqueInsuficiente(tentativa, instante), null)));
        try (var c = ds.getConnection(); var q = c.createStatement(); var r = q.executeQuery("SELECT o.status,s.etapa,s.vencimento_estoque,(SELECT count(*) FROM os_historico) h,(SELECT count(*) FROM os_outbox) m FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id")) {
            assertTrue(r.next()); assertEquals("AGUARDANDO_PECAS", r.getString(1)); assertEquals("PECAS", r.getString(2));
            assertEquals(instante.plus(Duration.ofDays(7)), r.getTimestamp(3).toInstant()); assertEquals(5, r.getInt(4)); assertEquals(1, r.getInt(5));
        }
    }
    @Test void falhaNoOutboxDesfazEstadoEHistorico() throws Exception {
        assertThrows(Exception.class, () -> repo.executar(saga, "DIAGNOSTICO", s -> {
            s.iniciarDiagnostico(); return new PostgresSagaRepository.Resultado(true, new PostgresSagaRepository.Mensagem(UUID.randomUUID(), "teste", 1, "exchange", "key", "correlacao", null, "json inválido"));
        }));
        try (var c = ds.getConnection(); var q = c.createStatement(); var r = q.executeQuery("SELECT o.status,s.versao,(SELECT count(*) FROM os_historico) FROM os_sagas s JOIN os_ordens o ON o.id=s.ordem_id")) {
            assertTrue(r.next()); assertEquals("RECEBIDA", r.getString(1)); assertEquals(0, r.getInt(2)); assertEquals(1, r.getInt(3));
        }
    }
    @Test void acessoConcorrenteSerializaTransicoes() throws Exception {
        var pool = Executors.newFixedThreadPool(2); var inicio = new CountDownLatch(1);
        try {
            var tarefa = (java.util.concurrent.Callable<Boolean>) () -> { inicio.await(); try {
                return repo.executar(saga, "DIAGNOSTICO", s -> { s.iniciarDiagnostico(); return new PostgresSagaRepository.Resultado(true, null); });
            } catch (IllegalStateException e) { return false; } };
            var a = pool.submit(tarefa); var b = pool.submit(tarefa); inicio.countDown();
            assertNotEquals(a.get(), b.get());
        } finally { pool.shutdownNow(); }
    }
}
