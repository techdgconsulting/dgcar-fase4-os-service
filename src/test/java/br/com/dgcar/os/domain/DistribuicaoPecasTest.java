package br.com.dgcar.os.domain;

import java.util.List;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import static br.com.dgcar.os.domain.DistribuicaoPecas.*;
import static org.junit.jupiter.api.Assertions.*;

class DistribuicaoPecasTest {
    @Test void associaMesmaPecaAOrcamentosDiferentesSemMisturarQuantidades() {
        var a=UUID.randomUUID();var b=UUID.randomUUID();
        var orcamentos=List.of(new Orcamento(10,1,a,List.of(new Item(5,2))),new Orcamento(11,2,b,List.of(new Item(5,1))),new Orcamento(12,3,null,List.of()));
        var resultado=validar(orcamentos,List.of(new Uso(b,List.of()),new Uso(a,List.of(new Item(5,1)))));
        assertEquals(List.of(new Conciliacao(10,1,a,List.of(new Item(5,1))),new Conciliacao(11,2,b,List.of())),resultado);
        assertThrows(IllegalArgumentException.class,()->validar(orcamentos,List.of(new Uso(a,List.of(new Item(5,1))))));
        assertThrows(IllegalArgumentException.class,()->validar(orcamentos,List.of(new Uso(a,List.of()),new Uso(b,List.of(new Item(5,2))))));
        assertThrows(IllegalArgumentException.class,()->validar(orcamentos,List.of(new Uso(a,List.of()),new Uso(b,List.of(new Item(6,1))))));
        assertThrows(IllegalArgumentException.class,()->validar(orcamentos,List.of(new Uso(a,List.of()),new Uso(a,List.of()),new Uso(b,List.of()))));
        assertThrows(IllegalArgumentException.class,()->validar(orcamentos,List.of(new Uso(a,List.of()),new Uso(b,List.of()),new Uso(UUID.randomUUID(),List.of()))));
    }
    @Test void rejeitaVinculosEItensInvalidos() {
        var reserva=UUID.randomUUID();
        assertThrows(IllegalArgumentException.class,()->new Orcamento(1,1,null,List.of(new Item(1,1))));
        assertThrows(IllegalArgumentException.class,()->new Orcamento(1,1,reserva,List.of()));
        assertThrows(IllegalArgumentException.class,()->new Uso(reserva,List.of(new Item(1,1),new Item(1,2))));
        assertThrows(IllegalArgumentException.class,()->validar(List.of(new Orcamento(1,1,reserva,List.of(new Item(1,1))),new Orcamento(2,2,reserva,List.of(new Item(2,1)))),List.of()));
        assertEquals(List.of(),validar(List.of(new Orcamento(1,1,null,List.of())),List.of()));
    }
}
