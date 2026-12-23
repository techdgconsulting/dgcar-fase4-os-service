package br.com.dgcar.os.domain;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/** Valida o uso de peças por reserva, sem consultar bancos de outros serviços. */
public final class DistribuicaoPecas {
    private DistribuicaoPecas() { }

    public record Item(long pecaId, int quantidade) {
        public Item { if (pecaId <= 0 || quantidade <= 0) throw new IllegalArgumentException("Peça ou quantidade inválida"); }
    }

    public record Orcamento(long id, int versao, UUID reservaId, List<Item> pecasAprovadas) {
        public Orcamento {
            if (id <= 0 || versao <= 0) throw new IllegalArgumentException("Orçamento inválido");
            pecasAprovadas = List.copyOf(Objects.requireNonNull(pecasAprovadas));
            if (pecasAprovadas.isEmpty() != (reservaId == null)) throw new IllegalArgumentException("Reserva incompatível com peças aprovadas");
            validarUnicos(pecasAprovadas);
        }
    }

    public record Uso(UUID reservaId, List<Item> pecas) {
        public Uso {
            Objects.requireNonNull(reservaId); pecas = List.copyOf(Objects.requireNonNull(pecas));
            validarUnicos(pecas);
        }
    }

    public record Conciliacao(long orcamentoId, int orcamentoVersao, UUID reservaId, List<Item> pecasUtilizadas) {
        public Conciliacao { pecasUtilizadas = List.copyOf(pecasUtilizadas); }
    }

    /** Exige uma declaração explícita por reserva, inclusive quando nenhuma peça foi usada. */
    public static List<Conciliacao> validar(List<Orcamento> orcamentos, List<Uso> usos) {
        Objects.requireNonNull(orcamentos); Objects.requireNonNull(usos);
        if (orcamentos.isEmpty()) throw new IllegalArgumentException("Orçamentos ausentes");
        Map<UUID, Orcamento> reservas = new HashMap<>(); var ids = new HashSet<Long>();
        for (var o : orcamentos) {
            Objects.requireNonNull(o);
            if (!ids.add(o.id())) throw new IllegalArgumentException("Orçamento duplicado");
            if (o.reservaId() != null && reservas.putIfAbsent(o.reservaId(), o) != null) throw new IllegalArgumentException("Reserva vinculada a mais de um orçamento");
        }
        Map<UUID, Uso> informados = new HashMap<>();
        for (var uso : usos) {
            Objects.requireNonNull(uso);
            var orcamento = reservas.get(uso.reservaId());
            if (orcamento == null || informados.putIfAbsent(uso.reservaId(), uso) != null) throw new IllegalArgumentException("Reserva desconhecida ou duplicada");
            var aprovadas = new HashMap<Long, Integer>();
            for (var item : orcamento.pecasAprovadas()) aprovadas.put(item.pecaId(), item.quantidade());
            for (var item : uso.pecas()) {
                Integer quantidade = aprovadas.get(item.pecaId());
                if (quantidade == null || item.quantidade() > quantidade) throw new IllegalArgumentException("Uso incompatível com o orçamento da reserva");
            }
        }
        if (informados.size() != reservas.size()) throw new IllegalArgumentException("Falta informar o uso de uma reserva");
        var resultado = new ArrayList<Conciliacao>();
        for (var o : orcamentos) if (o.reservaId() != null) {
            var pecas = new ArrayList<>(informados.get(o.reservaId()).pecas());
            pecas.sort(java.util.Comparator.comparingLong(Item::pecaId));
            resultado.add(new Conciliacao(o.id(), o.versao(), o.reservaId(), pecas));
        }
        resultado.sort(java.util.Comparator.comparingLong(Conciliacao::orcamentoId).thenComparingInt(Conciliacao::orcamentoVersao));
        return List.copyOf(resultado);
    }

    private static void validarUnicos(List<Item> itens) {
        var ids = new HashSet<Long>();
        for (var item : itens) if (!ids.add(Objects.requireNonNull(item).pecaId())) throw new IllegalArgumentException("Peça duplicada");
    }
}
