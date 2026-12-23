package br.com.dgcar.os.domain;

/** Estado público da ordem; a coordenação entre serviços pertence à Saga. */
public final class OrdemServico {
    public enum Status { RECEBIDA, EM_DIAGNOSTICO, AGUARDANDO_APROVACAO, AGUARDANDO_PECAS, EM_EXECUCAO, AGUARDANDO_CONCILIACAO, AGUARDANDO_COBRANCA, AGUARDANDO_PAGAMENTO, AGUARDANDO_RETIRADA, ENTREGUE, CANCELADA }
    private Status status = Status.RECEBIDA;

    static OrdemServico restaurar(Status status) {
        OrdemServico ordem = new OrdemServico();
        ordem.status = java.util.Objects.requireNonNull(status);
        return ordem;
    }

    public Status status() { return status; }

    void iniciarDiagnostico() {
        exigir(Status.RECEBIDA);
        status = Status.EM_DIAGNOSTICO;
    }

    void aguardarAprovacao() {
        if (status != Status.EM_DIAGNOSTICO && status != Status.EM_EXECUCAO) {
            throw new IllegalStateException("A ordem deve estar em diagnóstico ou execução");
        }
        status = Status.AGUARDANDO_APROVACAO;
    }

    void aguardarPecas() {
        if (status != Status.AGUARDANDO_APROVACAO && status != Status.AGUARDANDO_PECAS) {
            throw new IllegalStateException("A ordem não está aguardando peças aprovadas");
        }
        status = Status.AGUARDANDO_PECAS;
    }

    void iniciarExecucao() {
        if (status != Status.AGUARDANDO_APROVACAO && status != Status.AGUARDANDO_PECAS) {
            throw new IllegalStateException("A ordem não pode iniciar a execução");
        }
        status = Status.EM_EXECUCAO;
    }

    private void exigir(Status esperado) {
        if (status != esperado) throw new IllegalStateException("Status esperado: " + esperado);
    }
}
