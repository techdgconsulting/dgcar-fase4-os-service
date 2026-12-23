package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.Objects;

/** Localiza ou cria os cadastros usados na abertura completa de uma OS. */
public final class LocalizadorCadastroCustomer {
    private static final ObjectMapper JSON = new ObjectMapper()
        .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
        .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
    private final URI base;
    private final HttpClient http;

    public record Cliente(String documento,String nome,String telefone,String email,String cep,String logradouro,String bairro,String cidade,String uf) {}
    public record Veiculo(String placa,String marca,String modelo,Integer ano) {}
    public record Identificadores(long clienteId,long veiculoId) {}
    public static final class Conflito extends RuntimeException { public Conflito(String mensagem){super(mensagem);} }
    public static final class Indisponivel extends RuntimeException { public Indisponivel(Throwable causa){super(causa);} }

    public LocalizadorCadastroCustomer(String endereco){
        URI uri=URI.create(endereco);
        if(!("http".equals(uri.getScheme())||"https".equals(uri.getScheme()))||uri.getHost()==null||uri.getPort()==0||uri.getPort()>65535||uri.getRawUserInfo()!=null||uri.getRawQuery()!=null||uri.getRawFragment()!=null||!(uri.getRawPath().isEmpty()||"/".equals(uri.getRawPath())))throw new IllegalArgumentException("Endereço Customer inválido");
        base=uri;http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).build();
    }

    public Identificadores localizarOuCadastrar(Cliente cliente,Veiculo veiculo,String autorizacao){
        Objects.requireNonNull(cliente);Objects.requireNonNull(veiculo);
        if(cliente.documento()==null||!cliente.documento().matches("[0-9./-]{11,18}")||veiculo.placa()==null||!veiculo.placa().matches("(?i)[a-z]{3}-?[0-9][a-z0-9][0-9]{2}")||autorizacao==null||!autorizacao.startsWith("Bearer "))throw new IllegalArgumentException("Dados inválidos");
        String documento=cliente.documento().replaceAll("[./-]","");
        String placa=veiculo.placa().replace("-","").toUpperCase(java.util.Locale.ROOT);
        String caminhoCliente="/v1/clientes/documento/"+documento,caminhoVeiculo="/v1/veiculos/placa/"+placa;
        JsonNode encontrado=buscar(caminhoCliente,autorizacao);
        if(encontrado==null){
            var resposta=enviar("/v1/clientes",autorizacao,JSON.valueToTree(cliente));
            encontrado=resposta.status()==201?resposta.corpo():resposta.status()==409?buscar(caminhoCliente,autorizacao):falha(resposta.status());
            if(encontrado==null)throw new Conflito("Cliente não localizado após conflito");
        }
        long clienteId=id(encontrado,"id");
        JsonNode carro=buscar(caminhoVeiculo,autorizacao);
        if(carro==null){
            var dados=JSON.createObjectNode().put("clienteId",clienteId).put("placa",veiculo.placa()).put("marca",veiculo.marca()).put("modelo",veiculo.modelo());
            if(veiculo.ano()==null)dados.putNull("ano");else dados.put("ano",veiculo.ano());
            var resposta=enviar("/v1/veiculos",autorizacao,dados);
            carro=resposta.status()==201?resposta.corpo():resposta.status()==409?buscar(caminhoVeiculo,autorizacao):falha(resposta.status());
            if(carro==null)throw new Conflito("Veículo não localizado após conflito");
        }
        if(id(carro,"clienteId")!=clienteId)throw new Conflito("Veículo pertence a outro cliente");
        return new Identificadores(clienteId,id(carro,"id"));
    }
    private record Resposta(int status,JsonNode corpo) {}
    private JsonNode buscar(String caminho,String autorizacao){
        var resposta=requisicao(caminho,autorizacao,null);
        if(resposta.status()==404)return null;
        return resposta.status()==200?resposta.corpo():falha(resposta.status());
    }
    private Resposta enviar(String caminho,String autorizacao,JsonNode corpo){return requisicao(caminho,autorizacao,corpo);}
    private JsonNode falha(int status){
        if(status==400)throw new IllegalArgumentException("Cadastro inválido");
        if(status==404||status==409||status==422)throw new Conflito("Cadastro recusado pelo Customer");
        throw new Indisponivel(new IOException("Customer retornou resposta inesperada"));
    }
    private Resposta requisicao(String caminho,String autorizacao,JsonNode corpo){
        try{
            var b=HttpRequest.newBuilder(base.resolve(caminho)).timeout(Duration.ofSeconds(3)).header("Authorization",autorizacao);
            if(corpo==null)b.GET();else b.header("Content-Type","application/json").POST(HttpRequest.BodyPublishers.ofByteArray(JSON.writeValueAsBytes(corpo)));
            var resposta=http.send(b.build(),HttpResponse.BodyHandlers.ofInputStream());
            try(var fluxo=resposta.body()){
                byte[] bytes=fluxo.readNBytes(16385);if(bytes.length>16384)throw new IOException("Resposta excessiva");
                JsonNode json=null;if(resposta.statusCode()==200||resposta.statusCode()==201){json=JSON.readTree(bytes);if(json==null||!json.isObject())throw new IOException("Resposta inválida");}
                return new Resposta(resposta.statusCode(),json);
            }
        }catch(InterruptedException ex){Thread.currentThread().interrupt();throw new Indisponivel(ex);}
         catch(IOException|IllegalArgumentException ex){throw new Indisponivel(ex);}
    }
    private static long id(JsonNode dados,String campo){
        var valor=dados.path(campo);if(!valor.isIntegralNumber()||!valor.canConvertToLong()||valor.longValue()<=0)throw new Indisponivel(new IOException("Resposta inválida"));return valor.longValue();
    }
}
