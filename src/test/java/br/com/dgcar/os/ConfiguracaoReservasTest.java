package br.com.dgcar.os;

import static org.junit.jupiter.api.Assertions.*;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ConfiguracaoReservasTest {
 @Test void exigeCredencialDeReservaEValidaSegredoDeCancelamento(){
  String url="http://127.0.0.1:8083",token="a".repeat(40),cancelamento="b".repeat(40);
  assertThrows(IllegalArgumentException.class,()->OsApplication.configurarReservas(Map.of(),url));
  assertThrows(IllegalArgumentException.class,()->OsApplication.configurarReservas(Map.of("OS_CUSTOMER_ABERTURAS_TOKEN",token,"OS_CUSTOMER_CANCELAMENTO_TOKEN",token),url));
  assertNotNull(OsApplication.configurarReservas(Map.of("OS_CUSTOMER_ABERTURAS_TOKEN",token),url));
  assertNotNull(OsApplication.configurarReservas(Map.of("OS_CUSTOMER_ABERTURAS_TOKEN",token,"OS_CUSTOMER_CANCELAMENTO_TOKEN",cancelamento),url));
 }
}
