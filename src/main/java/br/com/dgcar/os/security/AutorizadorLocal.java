package br.com.dgcar.os.security;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.crypto.RSASSAVerifier;
import com.nimbusds.jwt.SignedJWT;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.interfaces.RSAPublicKey;
import java.security.spec.X509EncodedKeySpec;
import java.time.Clock;
import java.time.Duration;
import java.util.Base64;
import java.util.List;
import java.util.UUID;

/** Verificação local do contrato de tokens do Identity, sem consulta de revogação. */
public final class AutorizadorLocal {
 public enum Resultado { AUTORIZADO, NAO_AUTENTICADO, PROIBIDO }
 private final RSAPublicKey chave;private final String emissor,audiencia,kid;private final Clock clock;
 public AutorizadorLocal(RSAPublicKey chave,String emissor,String audiencia,String kid,Clock clock){
  if(chave==null||chave.getModulus().bitLength()<2048||emissor==null||emissor.isBlank()||audiencia==null||audiencia.isBlank()||kid==null||kid.isBlank()||clock==null)throw new IllegalArgumentException("Configuração de token inválida");
  this.chave=chave;this.emissor=emissor;this.audiencia=audiencia;this.kid=kid;this.clock=clock;
 }
 public static AutorizadorLocal configurar(String caminho,String emissor,String audiencia,String kid)throws Exception{
  String pem=Files.readString(Path.of(caminho)).trim();String inicio="-----BEGIN PUBLIC KEY-----",fim="-----END PUBLIC KEY-----";
  if(!pem.startsWith(inicio)||!pem.endsWith(fim))throw new IllegalArgumentException("Chave pública inválida");
  byte[] bytes=Base64.getDecoder().decode(pem.substring(inicio.length(),pem.length()-fim.length()).replaceAll("\\s",""));
  return new AutorizadorLocal((RSAPublicKey)KeyFactory.getInstance("RSA").generatePublic(new X509EncodedKeySpec(bytes)),emissor,audiencia,kid,Clock.systemUTC());
 }
 public Resultado autorizar(List<String> headers){
  if(headers==null||headers.size()!=1)return Resultado.NAO_AUTENTICADO;
  String header=headers.get(0);if(!header.startsWith("Bearer ")||header.length()>8200)return Resultado.NAO_AUTENTICADO;String token=header.substring(7);
  try{
   var jwt=SignedJWT.parse(token);var h=jwt.getHeader();
   if(!JWSAlgorithm.RS256.equals(h.getAlgorithm())||h.getType()==null||!"at+jwt".equals(h.getType().toString())||!kid.equals(h.getKeyID())||!jwt.verify(new RSASSAVerifier(chave)))return Resultado.NAO_AUTENTICADO;
   var c=jwt.getJWTClaimsSet();var agora=clock.instant();
   if(!emissor.equals(c.getIssuer())||c.getAudience()==null||!c.getAudience().contains(audiencia)||c.getIssueTime()==null||c.getExpirationTime()==null||c.getNotBeforeTime()==null)return Resultado.NAO_AUTENTICADO;
   var emitido=c.getIssueTime().toInstant();var expira=c.getExpirationTime().toInstant();
   if(emitido.isAfter(agora)||c.getNotBeforeTime().toInstant().isAfter(agora)||!expira.isAfter(agora)||!expira.isAfter(emitido)||Duration.between(emitido,expira).compareTo(Duration.ofMinutes(5))>0)return Resultado.NAO_AUTENTICADO;
   UUID.fromString(c.getSubject());UUID.fromString(c.getJWTID());String perfil=c.getStringClaim("perfil");
   if(!List.of("ATENDENTE","GESTOR","MECANICO","CLIENTE").contains(perfil))return Resultado.NAO_AUTENTICADO;
   if("CLIENTE".equals(perfil)){Object id=c.getClaim("clienteId");if(!(id instanceof Number n)||n.longValue()<=0||n.doubleValue()!=n.longValue())return Resultado.NAO_AUTENTICADO;}
   else if(c.getClaim("clienteId")!=null)return Resultado.NAO_AUTENTICADO;
   return "ATENDENTE".equals(perfil)||"GESTOR".equals(perfil)?Resultado.AUTORIZADO:Resultado.PROIBIDO;
  }catch(Exception e){return Resultado.NAO_AUTENTICADO;}
 }
 /** Retorna o cliente somente após a validação integral do token. */
 public Long clienteId(List<String> headers){
  if(autorizar(headers)!=Resultado.PROIBIDO)return null;
  try{var claims=SignedJWT.parse(headers.get(0).substring(7)).getJWTClaimsSet();return "CLIENTE".equals(claims.getStringClaim("perfil"))?((Number)claims.getClaim("clienteId")).longValue():null;}
  catch(Exception e){return null;}
 }
 /** Retorna o perfil somente para um token inteiramente validado. */
 public String perfil(List<String> headers){
  if(autorizar(headers)==Resultado.NAO_AUTENTICADO)return null;
  try{return SignedJWT.parse(headers.get(0).substring(7)).getJWTClaimsSet().getStringClaim("perfil");}
  catch(Exception e){return null;}
 }
 /** Identifica o operador apenas após autenticação e autorização completas. */
 public UUID operadorId(List<String> headers){
  if(autorizar(headers)!=Resultado.AUTORIZADO)return null;
  try{return UUID.fromString(SignedJWT.parse(headers.get(0).substring(7)).getJWTClaimsSet().getSubject());}
  catch(Exception e){return null;}
 }
 /** Identifica mecânico ou gestor após validar o token. */
 public UUID mecanicoOuGestorId(List<String> headers){
  String p=perfil(headers);if(!"MECANICO".equals(p)&&!"GESTOR".equals(p))return null;
  try{return UUID.fromString(SignedJWT.parse(headers.get(0).substring(7)).getJWTClaimsSet().getSubject());}
  catch(Exception e){return null;}
 }
 public String mecanicoOuGestorLogin(List<String> headers){
  if(mecanicoOuGestorId(headers)==null)return null;
  try{Object valor=SignedJWT.parse(headers.get(0).substring(7)).getJWTClaimsSet().getClaim("operadorLogin");if(!(valor instanceof String login)||login.isBlank()||login.length()>120||login.codePoints().anyMatch(Character::isISOControl))return null;return login;}
  catch(Exception e){return null;}
 }
 /** Recupera o login informativo apenas de um token de operador validado. */
 public String operadorLogin(List<String> headers){
  if(operadorId(headers)==null)return null;
  try{Object valor=SignedJWT.parse(headers.get(0).substring(7)).getJWTClaimsSet().getClaim("operadorLogin");if(!(valor instanceof String login)||login.isBlank()||login.length()>120||login.codePoints().anyMatch(Character::isISOControl))return null;return login;}
  catch(Exception e){return null;}
 }
}
