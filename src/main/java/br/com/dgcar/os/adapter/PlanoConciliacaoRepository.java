package br.com.dgcar.os.adapter;

import br.com.dgcar.os.domain.DistribuicaoPecas;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Reconstrói o plano exclusivamente a partir dos vínculos persistidos pelo OS. */
public final class PlanoConciliacaoRepository {
    private static final ObjectMapper JSON = new ObjectMapper();

    public List<DistribuicaoPecas.Conciliacao> calcular(Connection conexao, UUID saga, List<DistribuicaoPecas.Uso> usos) throws SQLException {
        java.util.Objects.requireNonNull(conexao); java.util.Objects.requireNonNull(saga);
        if (conexao.getAutoCommit()) throw new IllegalArgumentException("O plano exige uma transação local");
        try (var q=conexao.prepareStatement("SELECT 1 FROM os_sagas WHERE id=? FOR UPDATE")) {
            q.setObject(1,saga); try(var r=q.executeQuery()){if(!r.next())throw new IllegalArgumentException("Saga inexistente");}
        }
        try(var q=conexao.prepareStatement("SELECT EXISTS(SELECT 1 FROM os_reservas_confirmadas r WHERE r.saga_id=? AND NOT EXISTS(SELECT 1 FROM os_orcamentos_aprovados a WHERE a.saga_id=r.saga_id AND a.os_id=r.os_id AND a.orcamento_id=r.orcamento_id AND a.orcamento_versao=r.orcamento_versao))")) {
            q.setObject(1,saga);try(var r=q.executeQuery()){r.next();if(r.getBoolean(1))throw new IllegalStateException("Reserva sem orçamento aprovado correspondente");}
        }
        var orcamentos=new ArrayList<DistribuicaoPecas.Orcamento>();
        try(var q=conexao.prepareStatement("SELECT a.orcamento_id,a.orcamento_versao,r.reserva_id,a.itens FROM os_orcamentos_aprovados a LEFT JOIN os_reservas_confirmadas r ON r.saga_id=a.saga_id AND r.os_id=a.os_id AND r.orcamento_id=a.orcamento_id AND r.orcamento_versao=a.orcamento_versao WHERE a.saga_id=? ORDER BY a.orcamento_id,a.orcamento_versao")) {
            q.setObject(1,saga);try(var r=q.executeQuery()){while(r.next()){
                var itens=new ArrayList<DistribuicaoPecas.Item>();
                try {
                    var dados=JSON.readTree(r.getString(4));if(!dados.isArray())throw new IllegalStateException("Itens históricos inválidos");
                    for(var item:dados){var id=item.path("pecaId");var quantidade=item.path("quantidade");if(!id.isIntegralNumber()||!id.canConvertToLong()||!quantidade.isIntegralNumber()||!quantidade.canConvertToInt())throw new IllegalStateException("Item histórico inválido");itens.add(new DistribuicaoPecas.Item(id.longValue(),quantidade.intValue()));}
                } catch(java.io.IOException e){throw new SQLException("Itens históricos inválidos",e);}
                orcamentos.add(new DistribuicaoPecas.Orcamento(r.getLong(1),r.getInt(2),r.getObject(3,UUID.class),itens));
            }}
        }
        return DistribuicaoPecas.validar(orcamentos,usos);
    }
}
