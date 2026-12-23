package br.com.dgcar.os.application;

import br.com.dgcar.os.adapter.PostgresSagaRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Transição de aprovação e emissão da intenção de envio na mesma transação. */
public final class AprovacaoOrcamentoService {
    public record Item(long pecaId, int quantidade) {
        public Item { if (pecaId <= 0 || quantidade <= 0) throw new IllegalArgumentException("Item inválido"); }
    }
    public record Aprovacao(UUID mensagemId, UUID sagaId, UUID osId, long orcamentoId, int versao,
                            String correlationId, List<Item> itens) {
        public Aprovacao {
            Objects.requireNonNull(mensagemId); Objects.requireNonNull(sagaId); Objects.requireNonNull(osId); Objects.requireNonNull(itens);
            if (orcamentoId <= 0 || versao <= 0 || correlationId == null || correlationId.isBlank() || itens.size() > 1000) throw new IllegalArgumentException("Aprovação inválida");
            itens = List.copyOf(itens);
            var ids = new HashSet<Long>();
            for (var item : itens) if (!ids.add(item.pecaId())) throw new IllegalArgumentException("Peça duplicada");
        }
    }
    private static final ObjectMapper JSON = new ObjectMapper();
    private final PostgresSagaRepository repo;
    public AprovacaoOrcamentoService(PostgresSagaRepository repo) { this.repo = Objects.requireNonNull(repo); }
    public boolean aprovar(Aprovacao a) throws SQLException {
        Objects.requireNonNull(a);
        var conteudo=JSON.createObjectNode().put("orcamentoId",a.orcamentoId()).put("orcamentoVersao",a.versao()).put("correlationId",a.correlationId());
        var itens=conteudo.putArray("itens");
        a.itens().stream().sorted(java.util.Comparator.comparingLong(Item::pecaId)).forEach(item -> itens.addObject().put("pecaId",item.pecaId()).put("quantidade",item.quantidade()));
        return repo.executarAprovacao(a.sagaId(),a.osId(),a.mensagemId(),a.orcamentoId(),a.versao(),conteudo.toString(),saga -> {
            UUID operacao=UUID.randomUUID();
            var payload=JSON.createObjectNode().put("operationId",operacao.toString()).put("orcamentoId",a.orcamentoId()).put("orcamentoVersao",a.versao());
            String tipo, rota;
            if (a.itens().isEmpty()) {
                saga.aprovarSemPecas(operacao); tipo="SolicitarExecucao"; rota="execution.execucao.solicitar.v2";
            } else {
                saga.aprovarComPecas(operacao); tipo="SolicitarReservaPecas"; rota="catalog.reserva.solicitar.v2";
                payload.set("itens",itens.deepCopy());
            }
            return new PostgresSagaRepository.Resultado(true,new PostgresSagaRepository.Mensagem(UUID.randomUUID(),tipo,2,"dgcar.comandos.v1",rota,a.correlationId(),a.mensagemId(),payload.toString()));
        });
    }
    public boolean recusar(Aprovacao a)throws SQLException{
        Objects.requireNonNull(a);var conteudo=JSON.createObjectNode().put("tipo","OrcamentoRecusado").put("orcamentoId",a.orcamentoId()).put("orcamentoVersao",a.versao()).put("correlationId",a.correlationId());
        var itens=conteudo.putArray("itens");a.itens().stream().sorted(java.util.Comparator.comparingLong(Item::pecaId)).forEach(i->itens.addObject().put("pecaId",i.pecaId()).put("quantidade",i.quantidade()));
        return repo.executarRecusa(a.sagaId(),a.osId(),a.mensagemId(),a.orcamentoId(),a.versao(),conteudo.toString(),saga->{saga.recusarOrcamento();return new PostgresSagaRepository.Resultado(true,null);});
    }
}
