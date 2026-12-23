package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

/** Cliente de elegibilidade; o destino é definido na configuração do serviço. */
public final class ClienteCustomerLocal implements AberturaOsService.ValidadorCliente {
 private final URI base;private final HttpClient http;
 public ClienteCustomerLocal(int porta){this(enderecoLocal(porta));}
 public ClienteCustomerLocal(String endereco){
  URI uri=URI.create(endereco);
  if(!("http".equals(uri.getScheme())||"https".equals(uri.getScheme()))||uri.getHost()==null||uri.getPort()==0||uri.getPort()>65535||uri.getRawUserInfo()!=null||uri.getRawQuery()!=null||uri.getRawFragment()!=null||!(uri.getRawPath().isEmpty()||"/".equals(uri.getRawPath())))throw new IllegalArgumentException("Endereço Customer inválido");
  this.base=uri;this.http=HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).followRedirects(HttpClient.Redirect.NEVER).build();
 }
 private static String enderecoLocal(int porta){if(porta<=0||porta>65535)throw new IllegalArgumentException("Porta inválida");return "http://127.0.0.1:"+porta;}
 public boolean elegivel(long cliente,long veiculo,String autorizacao){
  try{
   var uri=base.resolve("/interno/v1/clientes/"+cliente+"/veiculos/"+veiculo+"/elegibilidade");
   if(autorizacao==null)throw new IllegalStateException("Autorização ausente");
   var req=HttpRequest.newBuilder(uri).timeout(Duration.ofSeconds(3)).header("Authorization",autorizacao).GET().build();
   var resposta=http.send(req,HttpResponse.BodyHandlers.ofInputStream());
   try(var corpo=resposta.body()){
    if(resposta.statusCode()!=200)throw new IllegalStateException("Resposta inválida");
    byte[] bytes=corpo.readNBytes(1025);if(bytes.length>1024)throw new IllegalStateException("Resposta excessiva");
    var json=new ObjectMapper().reader().with(com.fasterxml.jackson.core.JsonParser.Feature.STRICT_DUPLICATE_DETECTION).with(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS).readTree(bytes);
    if(json==null||!json.isObject()||json.size()!=1||!json.path("elegivel").isBoolean())throw new IllegalStateException("Resposta inválida");
    return json.path("elegivel").booleanValue();
   }
  }catch(InterruptedException e){Thread.currentThread().interrupt();throw new AberturaOsService.CustomerIndisponivel(e);}
   catch(Exception e){throw new AberturaOsService.CustomerIndisponivel(e);}
 }
}
