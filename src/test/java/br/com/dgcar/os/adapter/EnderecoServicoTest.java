package br.com.dgcar.os.adapter;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class EnderecoServicoTest {
 @Test void aceitaNomesDeServicosERecusaUrlsComComponentesInseguros() {
  assertEquals("billing",EnderecoServico.base("http://billing:8084").getHost());
  assertEquals("/v1/ordens/x",EnderecoServico.base("https://billing/").resolve("/v1/ordens/x").getPath());
  for(String url:new String[]{"ftp://billing", "http://user@billing", "http://billing/path", "http://billing?x=1", "http://billing#x", "http://billing:0"})
   assertThrows(IllegalArgumentException.class,()->EnderecoServico.base(url),url);
 }
}
