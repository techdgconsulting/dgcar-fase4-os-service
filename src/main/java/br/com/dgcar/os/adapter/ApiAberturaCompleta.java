package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import br.com.dgcar.os.security.AutorizadorLocal;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/** Entrada da abertura completa, restrita aos mesmos perfis da abertura simples. */
final class ApiAberturaCompleta {
 private static final ObjectMapper JSON=new ObjectMapper().enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION).enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS).disable(DeserializationFeature.ACCEPT_FLOAT_AS_INT).disable(MapperFeature.ALLOW_COERCION_OF_SCALARS);
 private record ItemServico(Long servicoId,Integer quantidade){}
 private record ItemPeca(Long pecaId,Integer quantidade){}
 private record Pedido(LocalizadorCadastroCustomer.Cliente cliente,LocalizadorCadastroCustomer.Veiculo veiculo,List<ItemServico> servicos,List<ItemPeca> pecas){}
 private ApiAberturaCompleta(){}
 static void tratar(HttpExchange e,CoordenadorAberturaCompleta coordenador,AutorizadorLocal auth)throws IOException{
  try(e){
   if(!"/v1/ordens/completa".equals(e.getRequestURI().getRawPath())||e.getRequestURI().getRawQuery()!=null){responder(e,404,"{}");return;}
   if(!"POST".equals(e.getRequestMethod())){e.getResponseHeaders().set("Allow","POST");responder(e,405,"{}");return;}
   var headers=e.getRequestHeaders().get("Authorization");var acesso=auth.autorizar(headers);
   if(acesso!=AutorizadorLocal.Resultado.AUTORIZADO){if(acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO)e.getResponseHeaders().set("WWW-Authenticate","Bearer");responder(e,acesso==AutorizadorLocal.Resultado.NAO_AUTENTICADO?401:403,"{}");return;}
   String tipo=e.getRequestHeaders().getFirst("Content-Type");if(tipo==null||!tipo.split(";",2)[0].trim().equalsIgnoreCase("application/json")){responder(e,415,"{}");return;}
   byte[] corpo=e.getRequestBody().readNBytes(4097);if(corpo.length>4096){responder(e,413,"{}");return;}
   try{
    var chaves=e.getRequestHeaders().get("Idempotency-Key");if(chaves==null||chaves.size()!=1)throw new IllegalArgumentException();UUID chave=UUID.fromString(chaves.get(0));if(!chave.toString().equalsIgnoreCase(chaves.get(0)))throw new IllegalArgumentException();
    Pedido pedido=JSON.readValue(corpo,Pedido.class);validar(pedido);var itens=new ArrayList<AberturaOsService.ItemInicial>();
    if(pedido.servicos()!=null)for(var item:pedido.servicos()){if(item==null||item.servicoId()==null||item.quantidade()==null)throw new IllegalArgumentException();itens.add(new AberturaOsService.ItemInicial("SERVICO",item.servicoId(),item.quantidade()));}
    if(pedido.pecas()!=null)for(var item:pedido.pecas()){if(item==null||item.pecaId()==null||item.quantidade()==null)throw new IllegalArgumentException();itens.add(new AberturaOsService.ItemInicial("PECA",item.pecaId(),item.quantidade()));}
    UUID operador=auth.operadorId(headers);if(operador==null)throw new IllegalArgumentException();
    var resultado=coordenador.abrir(chave,new CoordenadorAberturaCompleta.Requisicao(pedido.cliente(),pedido.veiculo(),itens),headers.get(0),operador,auth.operadorLogin(headers));
    responder(e,resultado.criada()?201:200,JSON.createObjectNode().put("osId",resultado.osId().toString()).put("sagaId",resultado.sagaId().toString()).put("numero",resultado.numero()).toString());
   }catch(com.fasterxml.jackson.core.JacksonException|IllegalArgumentException ex){responder(e,400,"{}");}
    catch(AberturaOsService.ClienteInvalido ex){responder(e,422,"{}");}
    catch(LocalizadorCadastroCustomer.Conflito|ConsultaItensAberturaCatalog.ItemInvalido|IllegalStateException ex){responder(e,409,"{}");}
    catch(AberturaOsService.CustomerIndisponivel|LocalizadorCadastroCustomer.Indisponivel|ConsultaItensAberturaCatalog.Indisponivel|SQLException ex){responder(e,503,"{}");}
  }
 }
 private static void validar(Pedido p){
  if(p==null||p.cliente()==null||p.veiculo()==null)throw new IllegalArgumentException();var c=p.cliente();var v=p.veiculo();
  if(c.documento()==null||!c.documento().matches("[0-9./-]{11,18}")||c.nome()==null||c.nome().trim().length()<2||c.nome().length()>100||c.email()==null||c.email().isBlank()||c.email().length()>100||c.telefone()!=null&&c.telefone().length()>20||c.cep()!=null&&!c.cep().isEmpty()&&!c.cep().matches("[0-9]{8}|[0-9]{5}-[0-9]{3}"))throw new IllegalArgumentException();
  String email=c.email().trim();int arroba=email.indexOf('@');if(arroba<=0||arroba!=email.lastIndexOf('@')||arroba==email.length()-1||email.chars().anyMatch(ch->Character.isWhitespace(ch)||Character.isISOControl(ch)))throw new IllegalArgumentException();
  if(c.logradouro()!=null&&c.logradouro().length()>200||c.bairro()!=null&&c.bairro().length()>100||c.cidade()!=null&&c.cidade().length()>100||c.uf()!=null&&c.uf().length()>2)throw new IllegalArgumentException();
  if(v.placa()==null||!v.placa().matches("(?i)[a-z]{3}-?[0-9][a-z0-9][0-9]{2}")||v.marca()==null||v.marca().trim().length()<2||v.marca().length()>50||v.modelo()==null||v.modelo().trim().length()<2||v.modelo().length()>100||v.ano()==null||v.ano()<1900||v.ano()>2100)throw new IllegalArgumentException();
 }
 private static void responder(HttpExchange e,int status,String json)throws IOException{byte[] bytes=json.getBytes(StandardCharsets.UTF_8);e.getResponseHeaders().set("Content-Type","application/json; charset=utf-8");e.getResponseHeaders().set("Cache-Control","no-store");e.sendResponseHeaders(status,bytes.length);try(var out=e.getResponseBody()){out.write(bytes);}}
}
