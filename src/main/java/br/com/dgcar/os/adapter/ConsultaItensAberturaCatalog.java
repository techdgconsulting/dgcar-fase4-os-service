package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService.ItemInicial;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.math.BigDecimal;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/** Consulta dados atuais no Catalog; não reserva estoque. */
public final class ConsultaItensAberturaCatalog {
    private static final ObjectMapper JSON=new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS);
    private final URI base;private final HttpClient http;
    public static final class ItemInvalido extends RuntimeException { public ItemInvalido(String mensagem){super(mensagem);} }
    public static final class Indisponivel extends RuntimeException { public Indisponivel(Throwable causa){super(causa);} }

    public ConsultaItensAberturaCatalog(String endereco){
        var uri=URI.create(endereco);
        if(!("http".equals(uri.getScheme())||"https".equals(uri.getScheme()))||uri.getHost()==null||uri.getPort()==0||uri.getPort()>65535||uri.getRawUserInfo()!=null||uri.getRawQuery()!=null||uri.getRawFragment()!=null||!(uri.getRawPath().isEmpty()||"/".equals(uri.getRawPath())))throw new IllegalArgumentException("Endereço Catalog inválido");
        base=uri;http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).build();
    }
    public List<br.com.dgcar.os.application.AberturaOsService.PrecoInicial> consultar(List<ItemInicial> itens,String autorizacao){
        if(itens==null||autorizacao==null||!autorizacao.startsWith("Bearer "))throw new IllegalArgumentException("Dados inválidos");
        var resultado=new ArrayList<br.com.dgcar.os.application.AberturaOsService.PrecoInicial>();
        for(var item:List.copyOf(itens)){
            var dados=consultar("/v1/itens/"+item.tipo()+"/"+item.referenciaId(),autorizacao);
            if(!dados.path("tipo").isTextual()||!item.tipo().equals(dados.path("tipo").textValue())||numero(dados,"id")!=item.referenciaId()||!dados.path("ativo").isBoolean()||!dados.path("descricao").isTextual()||dados.path("descricao").textValue().isBlank()||!dados.path("preco").isNumber())throw invalido();
            if(!dados.path("ativo").booleanValue())throw new ItemInvalido("Item inativo");
            BigDecimal preco=dados.path("preco").decimalValue();long versao=numero(dados,"versao");if(preco.signum()<0||versao<=0)throw invalido();
            if("PECA".equals(item.tipo())){
                var saldo=consultar("/v1/estoque/"+item.referenciaId(),autorizacao);
                if(numero(saldo,"pecaId")!=item.referenciaId())throw invalido();long disponivel=numero(saldo,"quantidadeDisponivel");if(disponivel<0)throw invalido();
                if(disponivel<item.quantidade())throw new ItemInvalido("Estoque insuficiente");
            }
            resultado.add(new br.com.dgcar.os.application.AberturaOsService.PrecoInicial(item.tipo(),item.referenciaId(),item.quantidade(),dados.path("descricao").textValue(),preco,versao));
        }
        return List.copyOf(resultado);
    }
    private JsonNode consultar(String caminho,String autorizacao){
        try{
            var req=HttpRequest.newBuilder(base.resolve(caminho)).timeout(Duration.ofSeconds(3)).header("Authorization",autorizacao).GET().build();
            var resposta=http.send(req,HttpResponse.BodyHandlers.ofInputStream());
            try(var corpo=resposta.body()){
                byte[] bytes=corpo.readNBytes(16385);if(bytes.length>16384)throw new IOException("Resposta excessiva");
                if(resposta.statusCode()==404)throw new ItemInvalido("Item inexistente");
                if(resposta.statusCode()!=200)throw new IOException("Catalog indisponível");
                var json=JSON.readTree(bytes);if(json==null||!json.isObject())throw new IOException("Resposta inválida");return json;
            }
        }catch(InterruptedException ex){Thread.currentThread().interrupt();throw new Indisponivel(ex);}
         catch(IOException ex){throw new Indisponivel(ex);}
    }
    private static long numero(JsonNode json,String campo){var n=json.path(campo);if(!n.isIntegralNumber()||!n.canConvertToLong())throw invalido();return n.longValue();}
    private static Indisponivel invalido(){return new Indisponivel(new IOException("Resposta inválida do Catalog"));}
}
