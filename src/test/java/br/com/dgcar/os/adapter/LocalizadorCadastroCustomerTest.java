package br.com.dgcar.os.adapter;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class LocalizadorCadastroCustomerTest {
    private static final LocalizadorCadastroCustomer.Cliente CLIENTE=new LocalizadorCadastroCustomer.Cliente("529.982.247-25","Cliente",null,"c@example.invalid",null,null,null,null,null);
    private static final LocalizadorCadastroCustomer.Veiculo VEICULO=new LocalizadorCadastroCustomer.Veiculo("abc-1d23","Marca","Modelo",2020);

    @Test void recuperaCadastrosCriadosConcorrentementeEVerificaTitularidade()throws Exception{
        var clienteGet=new AtomicInteger();var veiculoGet=new AtomicInteger();var dono=new AtomicInteger(7);
        var servidor=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        servidor.createContext("/v1/",e->{
            int status;String corpo="{}",caminho=e.getRequestURI().getRawPath();
            assertEquals("Bearer teste",e.getRequestHeaders().getFirst("Authorization"));
            if(caminho.equals("/v1/clientes/documento/52998224725")){status=clienteGet.incrementAndGet()==1?404:200;corpo="{\"id\":7}";}
            else if(caminho.equals("/v1/clientes")){status=409;}
            else if(caminho.equals("/v1/veiculos/placa/ABC1D23")){status=veiculoGet.incrementAndGet()==1?404:200;corpo="{\"id\":8,\"clienteId\":"+dono.get()+"}";}
            else if(caminho.equals("/v1/veiculos")){status=409;}
            else{status=500;}
            byte[] bytes=corpo.getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(status,bytes.length);try(var out=e.getResponseBody()){out.write(bytes);}
        });servidor.start();
        try{
            var localizador=new LocalizadorCadastroCustomer("http://127.0.0.1:"+servidor.getAddress().getPort());
            assertEquals(new LocalizadorCadastroCustomer.Identificadores(7,8),localizador.localizarOuCadastrar(CLIENTE,VEICULO,"Bearer teste"));
            dono.set(9);assertThrows(LocalizadorCadastroCustomer.Conflito.class,()->localizador.localizarOuCadastrar(CLIENTE,VEICULO,"Bearer teste"));
        }finally{servidor.stop(0);}
    }
    @Test void cadastraAusentesEInterrompeQuandoCustomerFalha()throws Exception{
        var estado=new AtomicInteger();var servidor=HttpServer.create(new InetSocketAddress("127.0.0.1",0),0);
        servidor.createContext("/v1/",e->{
            String caminho=e.getRequestURI().getRawPath();int status;String corpo="{}";
            if(estado.get()==1)status=503;
            else if(estado.get()==2)status=400;
            else if("GET".equals(e.getRequestMethod()))status=404;
            else if(caminho.equals("/v1/clientes")){status=201;corpo="{\"id\":7}";}
            else{status=201;corpo="{\"id\":8,\"clienteId\":7}";}
            byte[] bytes=corpo.getBytes(StandardCharsets.UTF_8);e.sendResponseHeaders(status,bytes.length);try(var out=e.getResponseBody()){out.write(bytes);}
        });servidor.start();
        try{
            var localizador=new LocalizadorCadastroCustomer("http://127.0.0.1:"+servidor.getAddress().getPort());
            assertEquals(new LocalizadorCadastroCustomer.Identificadores(7,8),localizador.localizarOuCadastrar(CLIENTE,VEICULO,"Bearer teste"));
            estado.set(1);assertThrows(LocalizadorCadastroCustomer.Indisponivel.class,()->localizador.localizarOuCadastrar(CLIENTE,VEICULO,"Bearer teste"));
            estado.set(2);assertThrows(IllegalArgumentException.class,()->localizador.localizarOuCadastrar(CLIENTE,VEICULO,"Bearer teste"));
            assertThrows(IllegalArgumentException.class,()->localizador.localizarOuCadastrar(CLIENTE,VEICULO,null));
        }finally{servidor.stop(0);}
    }
}
