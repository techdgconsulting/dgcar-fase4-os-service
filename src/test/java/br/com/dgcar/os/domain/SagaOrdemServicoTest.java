package br.com.dgcar.os.domain;
import static org.junit.jupiter.api.Assertions.*;
import java.time.*;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class SagaOrdemServicoTest {
    @Test void reservaEAceiteSaoNecessarios() {
        var ordem = new OrdemServico(); var saga = new SagaOrdemServico(ordem, Duration.ofDays(7));
        saga.iniciarDiagnostico(); saga.solicitarAprovacao();
        var tentativa = UUID.randomUUID(); var execucao = UUID.randomUUID();
        saga.aprovarComPecas(tentativa);
        assertFalse(saga.execucaoAceita(execucao));
        assertTrue(saga.reservaConfirmada(tentativa, execucao));
        assertEquals(OrdemServico.Status.AGUARDANDO_APROVACAO, ordem.status());
        assertTrue(saga.execucaoAceita(execucao));
        assertEquals(OrdemServico.Status.EM_EXECUCAO, ordem.status());
        assertFalse(saga.execucaoAceita(execucao));
    }
    @Test void esperaMantemPrazoEAceitaNovaTentativaDepoisDoVencimento() {
        var ordem = new OrdemServico(); var saga = new SagaOrdemServico(ordem, Duration.ofDays(7));
        saga.iniciarDiagnostico(); saga.solicitarAprovacao();
        var primeira = UUID.randomUUID(); var segunda = UUID.randomUUID(); var terceira = UUID.randomUUID();
        var inicio = Instant.parse("2026-01-01T12:00:00Z");
        saga.aprovarComPecas(primeira); assertTrue(saga.estoqueInsuficiente(primeira, inicio));
        assertFalse(saga.prazoVencido(inicio.plus(Duration.ofDays(7)).minusNanos(1)));
        assertTrue(saga.prazoVencido(inicio.plus(Duration.ofDays(7))));
        saga.tentarReservaNovamente(segunda);
        assertFalse(saga.reservaConfirmada(primeira, UUID.randomUUID()));
        assertTrue(saga.estoqueInsuficiente(segunda, inicio.plus(Duration.ofDays(8))));
        assertEquals(inicio.plus(Duration.ofDays(7)), saga.vencimentoEstoque());
        saga.tentarReservaNovamente(terceira); var execucao = UUID.randomUUID();
        assertTrue(saga.reservaConfirmada(terceira, execucao));
        assertEquals(OrdemServico.Status.AGUARDANDO_PECAS, ordem.status());
        assertFalse(saga.execucaoAceita(UUID.randomUUID()));
        assertTrue(saga.execucaoAceita(execucao)); assertNull(saga.vencimentoEstoque());
    }
    @Test void recusaDeComplementoExigeDecisaoEOutraConfirmacao() {
        var ordem = new OrdemServico(); var saga = new SagaOrdemServico(ordem, Duration.ofDays(7));
        saga.iniciarDiagnostico(); saga.solicitarAprovacao(); var primeira = UUID.randomUUID();
        saga.aprovarSemPecas(primeira); saga.execucaoAceita(primeira);
        saga.solicitarAprovacao(); saga.recusarComplemento();
        assertEquals(OrdemServico.Status.AGUARDANDO_APROVACAO, ordem.status());
        assertEquals(SagaOrdemServico.Etapa.DECISAO_OPERACIONAL, saga.etapa());
        var retomada = UUID.randomUUID(); saga.autorizarRetomada(retomada);
        assertTrue(saga.execucaoAceita(retomada));
        assertEquals(OrdemServico.Status.EM_EXECUCAO, ordem.status());
    }
    @Test void rejeitaTransicoesInvalidas() {
        assertThrows(IllegalArgumentException.class, () -> new SagaOrdemServico(new OrdemServico(), Duration.ZERO));
        var saga = new SagaOrdemServico(new OrdemServico(), Duration.ofDays(7));
        saga.iniciarDiagnostico(); saga.solicitarAprovacao();
        assertThrows(IllegalStateException.class, saga::recusarComplemento);
        var tentativa = UUID.randomUUID(); saga.aprovarComPecas(tentativa);
        assertTrue(saga.estoqueInsuficiente(tentativa, Instant.now()));
        assertThrows(IllegalArgumentException.class, () -> saga.tentarReservaNovamente(tentativa));
        assertFalse(saga.estoqueInsuficiente(tentativa, Instant.now()));
    }
}
