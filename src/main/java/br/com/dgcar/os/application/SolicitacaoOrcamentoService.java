package br.com.dgcar.os.application;

import br.com.dgcar.os.adapter.PostgresSagaRepository;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.math.BigDecimal;
import java.math.RoundingMode;
import java.sql.SQLException;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public final class SolicitacaoOrcamentoService {
    public enum Tipo { PECA, SERVICO }
    public record Item(Tipo tipo,long referenciaId,String descricao,int quantidade,BigDecimal precoUnitario) {
        public Item {
            Objects.requireNonNull(tipo);Objects.requireNonNull(precoUnitario);
            if(referenciaId<=0||descricao==null||descricao.isBlank()||quantidade<=0||precoUnitario.signum()<0)throw new IllegalArgumentException("Item inválido");
            try{precoUnitario=precoUnitario.setScale(2,RoundingMode.UNNECESSARY);}catch(ArithmeticException e){throw new IllegalArgumentException("Preço inválido",e);}
            if(precoUnitario.precision()>15)throw new IllegalArgumentException("Preço excede limite");
        }
    }
    public record Diagnostico(UUID mensagemId,UUID sagaId,UUID osId,UUID diagnosticoId,int versao,String correlacao,List<Item> itens) {
        public Diagnostico {
            Objects.requireNonNull(mensagemId);Objects.requireNonNull(sagaId);Objects.requireNonNull(osId);Objects.requireNonNull(diagnosticoId);Objects.requireNonNull(itens);
            if(versao<=0||correlacao==null||correlacao.isBlank()||itens.isEmpty()||itens.size()>1000)throw new IllegalArgumentException("Diagnóstico inválido");
            itens=List.copyOf(itens);var unicos=new HashSet<String>();for(var i:itens)if(!unicos.add(i.tipo()+":"+i.referenciaId()))throw new IllegalArgumentException("Item duplicado");
        }
    }
    private static final ObjectMapper JSON=new ObjectMapper();private final PostgresSagaRepository repo;
    public SolicitacaoOrcamentoService(PostgresSagaRepository repo){this.repo=Objects.requireNonNull(repo);}
    public boolean solicitar(Diagnostico d)throws SQLException{
        Objects.requireNonNull(d);var conteudo=JSON.createObjectNode().put("diagnosticoId",d.diagnosticoId().toString()).put("orcamentoVersao",d.versao()).put("correlationId",d.correlacao());
        var itens=conteudo.putArray("itens");d.itens().stream().sorted(java.util.Comparator.comparing(Item::tipo).thenComparingLong(Item::referenciaId)).forEach(i->itens.addObject().put("tipo",i.tipo().name()).put("referenciaId",i.referenciaId()).put("descricao",i.descricao()).put("quantidade",i.quantidade()).put("precoUnitario",i.precoUnitario()));
        return repo.executarDiagnostico(d.sagaId(),d.osId(),d.mensagemId(),conteudo.toString(),saga->{
            saga.solicitarAprovacao();var payload=conteudo.deepCopy();payload.remove("correlationId");payload.put("operationId",UUID.randomUUID().toString());
            return new PostgresSagaRepository.Resultado(true,new PostgresSagaRepository.Mensagem(UUID.randomUUID(),"SolicitarOrcamento",2,"dgcar.comandos.v1","billing.orcamento.solicitar.v2",d.correlacao(),d.mensagemId(),payload.toString()));
        });
    }
}
