package br.com.dgcar.os;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class HealthServerTest {
    @Test void separaVidaDeProntidaoERecuperaDependencias() throws Exception {
        var workers = new AtomicBoolean(true);
        var banco = new AtomicBoolean(true);
        var rabbit = new AtomicBoolean(true);
        try (var servidor = HealthServer.iniciar(0, workers::get, banco::get, rabbit::get)) {
            assertEquals(200, status(servidor, "/live", "GET"));
            assertEquals(200, status(servidor, "/ready", "GET"));
            banco.set(false);
            assertEquals(200, status(servidor, "/live", "GET"));
            assertEquals(503, status(servidor, "/ready", "GET"));
            banco.set(true); rabbit.set(false);
            assertEquals(503, status(servidor, "/ready", "GET"));
            rabbit.set(true);
            assertEquals(200, status(servidor, "/ready", "GET"));
            workers.set(false);
            assertEquals(503, status(servidor, "/live", "GET"));
            assertEquals(503, status(servidor, "/ready", "GET"));
            assertEquals(405, status(servidor, "/live", "POST"));
            assertEquals(404, status(servidor, "/live/outro", "GET"));
        }
    }

    @Test void falhaTecnicaNaoExpoeDetalhes() throws Exception {
        try (var servidor = HealthServer.iniciar(0, () -> true, () -> { throw new IllegalStateException("segredo"); }, () -> true)) {
            var resposta = requisicao(servidor, "/ready", "GET");
            assertEquals(503, resposta.statusCode());
            assertEquals("indisponivel\n", resposta.body());
        }
        assertThrows(IllegalArgumentException.class, () -> HealthServer.iniciar(65536, () -> true, () -> true, () -> true));
    }

    private static int status(HealthServer servidor, String caminho, String metodo) throws Exception {
        return requisicao(servidor, caminho, metodo).statusCode();
    }

    private static HttpResponse<String> requisicao(HealthServer servidor, String caminho, String metodo) throws Exception {
        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + servidor.porta() + caminho))
                .method(metodo, HttpRequest.BodyPublishers.noBody()).build();
        return HttpClient.newHttpClient().send(request, HttpResponse.BodyHandlers.ofString());
    }
}
