package br.com.dgcar.os.adapter;
import br.com.dgcar.os.security.AutorizadorLocal;
import com.nimbusds.jose.*;
import com.nimbusds.jose.crypto.RSASSASigner;
import com.nimbusds.jwt.*;
import java.security.*;
import java.security.interfaces.*;
import java.time.*;
import java.util.*;
import java.nio.file.*;
final class CredenciaisTeste {
 static final String ISS="identity-local",AUD="dgcar-local",KID="teste";
 final KeyPair par;
 CredenciaisTeste()throws Exception{var gerador=KeyPairGenerator.getInstance("RSA");gerador.initialize(2048);par=gerador.generateKeyPair();}
 AutorizadorLocal autorizador(){return new AutorizadorLocal((RSAPublicKey)par.getPublic(),ISS,AUD,KID,Clock.systemUTC());}
 String token(String perfil,Instant agora)throws Exception{
  return token(perfil,agora,null);
 }
 String token(String perfil,Instant agora,String operadorLogin)throws Exception{
  var b=new JWTClaimsSet.Builder().issuer(ISS).audience(AUD).subject(UUID.randomUUID().toString()).jwtID(UUID.randomUUID().toString()).issueTime(Date.from(agora)).notBeforeTime(Date.from(agora)).expirationTime(Date.from(agora.plusSeconds(300))).claim("perfil",perfil);
  if("CLIENTE".equals(perfil))b.claim("clienteId",1L);
  if(operadorLogin!=null)b.claim("operadorLogin",operadorLogin);
  var jwt=new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.RS256).type(new JOSEObjectType("at+jwt")).keyID(KID).build(),b.build());jwt.sign(new RSASSASigner((RSAPrivateKey)par.getPrivate()));return "Bearer "+jwt.serialize();
 }
 Path chavePublica()throws Exception{var p=Files.createTempFile("dgcar-public-",".pem");Files.writeString(p,"-----BEGIN PUBLIC KEY-----\n"+Base64.getMimeEncoder(64,new byte[]{'\n'}).encodeToString(par.getPublic().getEncoded())+"\n-----END PUBLIC KEY-----\n");return p;}
}
