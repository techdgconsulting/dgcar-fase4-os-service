package br.com.dgcar.os.adapter;

import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class LoginOperadorTest {
 @Test void usaSomenteLoginDeOperadorAutenticadoEValido()throws Exception{
  var cred=new CredenciaisTeste();var auth=cred.autorizador();var agora=Instant.now();
  assertEquals("atendente.teste",auth.operadorLogin(List.of(cred.token("ATENDENTE",agora,"atendente.teste"))));
  assertNull(auth.operadorLogin(List.of(cred.token("GESTOR",agora))));
  assertNull(auth.operadorLogin(List.of(cred.token("CLIENTE",agora,"cliente"))));
  assertNull(auth.operadorLogin(List.of(cred.token("ATENDENTE",agora,"nome\nforjado"))));
  assertNull(auth.operadorLogin(List.of("Bearer inválido")));
 }
}
