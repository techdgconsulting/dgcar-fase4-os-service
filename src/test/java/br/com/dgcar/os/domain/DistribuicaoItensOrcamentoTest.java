package br.com.dgcar.os.domain;

import static org.junit.jupiter.api.Assertions.*;
import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class DistribuicaoItensOrcamentoTest {
    private static final DistribuicaoItensOrcamento.Referencia PECA=new DistribuicaoItensOrcamento.Referencia("PECA",7);
    private static DistribuicaoItensOrcamento.Preco preco(String valor){return new DistribuicaoItensOrcamento.Preco("Filtro",new BigDecimal(valor));}
    private static DistribuicaoItensOrcamento.Linha linha(int qtd,String valor){return new DistribuicaoItensOrcamento.Linha(PECA,qtd,preco(valor));}
    @Test void quantidadeMenorPreservaUnidadesMaisAntigas(){
        var resultado=DistribuicaoItensOrcamento.distribuir(List.of(linha(2,"10"),linha(3,"20")),Map.of(PECA,3),Map.of());
        assertEquals(List.of(linha(2,"10"),linha(1,"20")),resultado);
    }
    @Test void excedenteUsaPrecoAtualEItensSemDiagnosticoPermanecem(){
        var servico=new DistribuicaoItensOrcamento.Referencia("SERVICO",4);var anterior=new DistribuicaoItensOrcamento.Linha(servico,1,preco("7"));
        var resultado=DistribuicaoItensOrcamento.distribuir(List.of(linha(2,"10"),anterior,linha(1,"20")),Map.of(PECA,5),Map.of(PECA,preco("30")));
        assertEquals(List.of(linha(2,"10"),anterior,linha(1,"20"),linha(2,"30")),resultado);
    }
    @Test void novoItemUsaCatalogERejeitaPrecoAusente(){
        var diagnostico=new LinkedHashMap<DistribuicaoItensOrcamento.Referencia,Integer>();diagnostico.put(PECA,2);
        assertEquals(List.of(linha(2,"30")),DistribuicaoItensOrcamento.distribuir(List.of(),diagnostico,Map.of(PECA,preco("30"))));
        assertThrows(IllegalArgumentException.class,()->DistribuicaoItensOrcamento.distribuir(List.of(),diagnostico,Map.of()));
        assertThrows(IllegalArgumentException.class,()->DistribuicaoItensOrcamento.distribuir(List.of(),Map.of(PECA,0),Map.of()));
    }
}
