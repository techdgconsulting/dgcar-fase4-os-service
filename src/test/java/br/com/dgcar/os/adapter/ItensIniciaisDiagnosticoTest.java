package br.com.dgcar.os.adapter;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class ItensIniciaisDiagnosticoTest {
 @Test void diagnosticoPrevaleceERepeticoesIniciaisSaoConsolidadas()throws Exception{
  var json=new ObjectMapper();var iniciais=json.readTree("[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":2},{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":3},{\"tipo\":\"SERVICO\",\"referenciaId\":2,\"quantidade\":1}]");
  var resultado=RecebimentoDiagnosticoRepository.combinar(iniciais,json.readTree("[{\"tipo\":\"SERVICO\",\"referenciaId\":2,\"quantidade\":4}]"));
  assertEquals(2,resultado.size());assertEquals(5,resultado.get(0).path("quantidade").asInt());assertEquals(4,resultado.get(1).path("quantidade").asInt());
  assertThrows(IllegalArgumentException.class,()->RecebimentoDiagnosticoRepository.combinar(iniciais,json.readTree("[{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":1},{\"tipo\":\"PECA\",\"referenciaId\":1,\"quantidade\":2}]")));
 }
}
