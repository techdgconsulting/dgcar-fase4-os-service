package br.com.dgcar.os.domain;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Modelo de domínio em memória. Persistência e envio de mensagens são responsabilidades externas. */
public final class SagaOrdemServico {
    public enum Etapa { RECEBIDA, DIAGNOSTICO, APROVACAO, RESERVA, PECAS, ACEITE_EXECUCAO, EXECUCAO, DECISAO_OPERACIONAL, BAIXA_ESTOQUE, LIBERACAO_ESTOQUE, CONSOLIDACAO_COBRANCA, COBRANCA, PAGAMENTO, DIVERGENCIA_COBRANCA, AGUARDANDO_RETIRADA, ENTREGUE, CANCELADA, INTERRUPCAO_CANCELAMENTO, AGUARDANDO_LIBERACAO_CANCELAMENTO, CONCILIACAO_CANCELAMENTO, DECISAO_FINANCEIRA_CANCELAMENTO, COBRANCA_CANCELAMENTO_PENDENTE, PAUSANDO_COMPLEMENTO, RETOMANDO_COMPLEMENTO, REVISAO_PAUSA_COMPLEMENTO }
    private final OrdemServico ordem;
    private final Duration prazoEstoque;
    private Etapa etapa = Etapa.RECEBIDA;
    private UUID tentativaReserva;
    private UUID solicitacaoExecucao;
    private Instant vencimentoEstoque;
    private boolean complemento;

    public record Estado(OrdemServico.Status status, Etapa etapa, Duration prazoEstoque,
                         UUID tentativaReserva, UUID solicitacaoExecucao, Instant vencimentoEstoque,
                         boolean complemento) { }

    public Estado estado() {
        return new Estado(ordem.status(), etapa, prazoEstoque, tentativaReserva, solicitacaoExecucao, vencimentoEstoque, complemento);
    }

    public static SagaOrdemServico restaurar(Estado estado) {
        Objects.requireNonNull(estado);
        SagaOrdemServico saga = new SagaOrdemServico(OrdemServico.restaurar(estado.status()), estado.prazoEstoque(), true);
        saga.etapa = Objects.requireNonNull(estado.etapa());
        saga.tentativaReserva = estado.tentativaReserva();
        saga.solicitacaoExecucao = estado.solicitacaoExecucao();
        saga.vencimentoEstoque = estado.vencimentoEstoque();
        saga.complemento = estado.complemento();
        return saga;
    }

    public SagaOrdemServico(OrdemServico ordem, Duration prazoEstoque) {
        this(ordem, prazoEstoque, false);
    }
    private SagaOrdemServico(OrdemServico ordem, Duration prazoEstoque, boolean restauracao) {
        this.ordem = Objects.requireNonNull(ordem);
        this.prazoEstoque = Objects.requireNonNull(prazoEstoque);
        if (prazoEstoque.isNegative() || prazoEstoque.isZero()) throw new IllegalArgumentException("Prazo deve ser positivo");
        if (!restauracao && ordem.status() != OrdemServico.Status.RECEBIDA) throw new IllegalArgumentException("Ordem deve estar recebida");
    }
    public Etapa etapa() { return etapa; }
    public Instant vencimentoEstoque() { return vencimentoEstoque; }
    public boolean prazoVencido(Instant agora) { return vencimentoEstoque != null && !Objects.requireNonNull(agora).isBefore(vencimentoEstoque); }

    public void iniciarDiagnostico() { exigir(Etapa.RECEBIDA); ordem.iniciarDiagnostico(); etapa = Etapa.DIAGNOSTICO; }
    public void solicitarAprovacao() {
        if (etapa != Etapa.DIAGNOSTICO && etapa != Etapa.EXECUCAO) throw new IllegalStateException("Etapa incompatível com orçamento");
        complemento = etapa == Etapa.EXECUCAO;
        ordem.aguardarAprovacao(); etapa = Etapa.APROVACAO;
        vencimentoEstoque = null;
    }
    public void aprovarComPecas(UUID tentativa) {
        exigir(Etapa.APROVACAO); tentativaReserva = Objects.requireNonNull(tentativa); etapa = Etapa.RESERVA;
    }
    public void aprovarSemPecas(UUID solicitacao) {
        exigir(Etapa.APROVACAO); solicitacaoExecucao = Objects.requireNonNull(solicitacao); etapa = Etapa.ACEITE_EXECUCAO;
    }
    public boolean estoqueInsuficiente(UUID tentativa, Instant agora) {
        Objects.requireNonNull(tentativa); Objects.requireNonNull(agora);
        if (etapa != Etapa.RESERVA || !tentativa.equals(tentativaReserva)) return false;
        Instant vencimento = vencimentoEstoque == null ? agora.plus(prazoEstoque) : vencimentoEstoque;
        ordem.aguardarPecas(); vencimentoEstoque = vencimento; etapa = Etapa.PECAS; return true;
    }
    public void tentarReservaNovamente(UUID tentativa) {
        exigir(Etapa.PECAS); Objects.requireNonNull(tentativa);
        if (tentativa.equals(tentativaReserva)) throw new IllegalArgumentException("Nova tentativa exige outro identificador");
        tentativaReserva = tentativa; etapa = Etapa.RESERVA;
    }
    public boolean reservaConfirmada(UUID tentativa, UUID solicitacao) {
        Objects.requireNonNull(tentativa); Objects.requireNonNull(solicitacao);
        if (etapa != Etapa.RESERVA || !tentativa.equals(tentativaReserva)) return false;
        solicitacaoExecucao = solicitacao; etapa = Etapa.ACEITE_EXECUCAO; return true;
    }
    public boolean execucaoAceita(UUID solicitacao) {
        Objects.requireNonNull(solicitacao);
        if (etapa != Etapa.ACEITE_EXECUCAO || !solicitacao.equals(solicitacaoExecucao)) return false;
        ordem.iniciarExecucao(); etapa = Etapa.EXECUCAO; vencimentoEstoque = null; return true;
    }
    public void recusarComplemento() {
        exigir(Etapa.APROVACAO);
        if (!complemento) throw new IllegalStateException("Orçamento não é complementar");
        etapa = Etapa.DECISAO_OPERACIONAL;
    }
    public void recusarOrcamento() {
        exigir(Etapa.APROVACAO);etapa=Etapa.DECISAO_OPERACIONAL;
    }
    public void autorizarRetomada(UUID solicitacao) {
        exigir(Etapa.DECISAO_OPERACIONAL);if(!complemento)throw new IllegalStateException("Retomada exige complemento anterior"); solicitacaoExecucao = Objects.requireNonNull(solicitacao); etapa = Etapa.ACEITE_EXECUCAO;
    }
    private void exigir(Etapa esperada) {
        if (etapa != esperada) throw new IllegalStateException("Etapa esperada: " + esperada);
    }
}
