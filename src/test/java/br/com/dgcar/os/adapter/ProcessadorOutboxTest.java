package br.com.dgcar.os.adapter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ProcessadorOutboxTest {
    @Test void falhasRecuamAteLimiteESucessoReiniciaAtraso() throws Exception {
        AtomicInteger chamadas = new AtomicInteger();
        List<Exception> falhas = new ArrayList<>();
        var worker = new ProcessadorOutbox(() -> {
            int n = chamadas.incrementAndGet();
            if (n <= 4 || n == 7) throw new IOException("indisponível");
            return n == 5;
        }, falhas::add, 300, 100, 250);
        assertEquals(100, worker.executarCiclo());
        assertEquals(200, worker.executarCiclo());
        assertEquals(250, worker.executarCiclo());
        assertEquals(250, worker.executarCiclo());
        assertEquals(0, worker.executarCiclo());
        assertEquals(300, worker.executarCiclo());
        assertEquals(100, worker.executarCiclo());
        assertEquals(5, falhas.size());
    }

    @Test void interrupcaoEhPropagadaSemRegistrarComoFalha() {
        List<Exception> falhas = new ArrayList<>();
        var worker = new ProcessadorOutbox(() -> { throw new InterruptedException(); }, falhas::add, 1, 1, 1);
        try {
            assertThrows(InterruptedException.class, worker::executarCiclo);
            assertTrue(Thread.currentThread().isInterrupted());
            assertTrue(falhas.isEmpty());
        } finally { Thread.interrupted(); }
    }

    @Test void rejeitaIntervalosInvalidos() {
        assertThrows(IllegalArgumentException.class, () -> new ProcessadorOutbox(() -> false, e -> {}, 1, 2, 1));
    }
}

