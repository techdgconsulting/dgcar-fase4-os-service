package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import java.io.IOException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Consulta somente os dados cadastrais necessários à apresentação da OS. */
public final class ConsultaDadosCustomer implements ApiLocalOs.ConsultaCadastro {
 private static final com.fasterxml.jackson.databind.ObjectMapper JSON=JsonMapper.builder().enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).build();
 private final java.net.URI base;private final String token;private final HttpClient http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).build();
 public ConsultaDadosCustomer(String endereco,String token){this.base=EnderecoServico.base(endereco);if(token==null||!token.matches("[A-Za-z0-9_-]{32,256}"))throw new IllegalArgumentException("Credencial Customer inválida");this.token=token;}
 public ApiLocalOs.Cadastro consultar(long cliente,long veiculo)throws IOException{
  if(cliente<=0||veiculo<=0)throw new IllegalArgumentException("Identificadores inválidos");var req=HttpRequest.newBuilder(base.resolve("/interno/v1/clientes/"+cliente+"/veiculos/"+veiculo+"/dados-os")).timeout(Duration.ofSeconds(3)).header("X-DGCar-Service-Token",token).GET().build();
  try{var resp=http.send(req,HttpResponse.BodyHandlers.ofInputStream());try(var corpo=resp.body()){if(resp.statusCode()!=200)throw new IOException("Dados Customer indisponíveis");byte[] raw=corpo.readNBytes(8193);if(raw.length>8192)throw new IOException("Resposta excessiva");var n=JSON.readTree(raw);if(n==null||!n.isObject()||!n.path("clienteId").isIntegralNumber()||!n.path("clienteId").canConvertToLong()||!n.path("veiculoId").isIntegralNumber()||!n.path("veiculoId").canConvertToLong()||n.path("clienteId").longValue()!=cliente||n.path("veiculoId").longValue()!=veiculo)throw new IOException("Resposta Customer incompatível");String nome=texto(n,"clienteNome",false),documento=texto(n,"clienteDocumento",true),placa=texto(n,"veiculoPlaca",false),marca=texto(n,"marca",true),modelo=texto(n,"modelo",true);var ano=n.path("ano");if(!ano.isNull()&&(!ano.isIntegralNumber()||!ano.canConvertToInt()))throw new IOException("Ano inválido");String descricao=marca==null||modelo==null||ano.isNull()?null:marca+" "+modelo+" "+ano.intValue();return new ApiLocalOs.Cadastro(nome,documento,placa,descricao);}}
  catch(InterruptedException ex){Thread.currentThread().interrupt();throw new IOException("Consulta interrompida",ex);}
 }
 private static String texto(com.fasterxml.jackson.databind.JsonNode n,String campo,boolean nulo)throws IOException{var v=n.get(campo);if(v==null)throw new IOException("Campo ausente");if(v.isNull()){if(nulo)return null;throw new IOException("Campo ausente");}if(!v.isTextual()||v.textValue().isBlank()||v.textValue().length()>200||v.textValue().codePoints().anyMatch(Character::isISOControl))throw new IOException("Campo inválido");return v.textValue();}
}
