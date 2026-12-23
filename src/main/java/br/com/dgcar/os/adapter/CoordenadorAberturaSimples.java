package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

/** Prepara fotografias dos itens antes da abertura com cadastros existentes. */
final class CoordenadorAberturaSimples {
    private record Conteudo(String modalidade,long clienteId,long veiculoId,List<AberturaOsService.ItemInicial> itens) {}
    private final AberturaOsService abertura;
    private final CoordenadorAberturaCompleta.ConsultaCatalog catalog;
    CoordenadorAberturaSimples(AberturaOsService abertura,CoordenadorAberturaCompleta.ConsultaCatalog catalog){this.abertura=java.util.Objects.requireNonNull(abertura);this.catalog=java.util.Objects.requireNonNull(catalog);}
    AberturaOsService.Resultado abrir(UUID chave,long cliente,long veiculo,List<AberturaOsService.ItemInicial> itens,String autorizacao,UUID operador,String login)throws SQLException{
        if(chave==null||cliente<=0||veiculo<=0||itens==null||itens.isEmpty()||itens.size()>500||autorizacao==null||!autorizacao.startsWith("Bearer ")||operador==null)throw new IllegalArgumentException("Dados inválidos");
        var seguros=List.copyOf(itens);byte[] digest;
        try{digest=java.security.MessageDigest.getInstance("SHA-256").digest(new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsBytes(new Conteudo("SIMPLES_COM_ITENS",cliente,veiculo,seguros)));}
        catch(java.security.NoSuchAlgorithmException|com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalStateException("Não foi possível identificar a requisição",ex);}
        abertura.vincularAberturaCompleta(chave,digest);var existente=abertura.consultarResultadoCompleta(chave,digest);if(existente!=null)return existente;
        var precos=abertura.consultarPrecosPreparados(chave,digest);if(precos==null)precos=abertura.registrarPrecosPreparados(chave,digest,seguros,catalog.consultar(seguros,autorizacao));
        return abertura.abrirCompleta(chave,cliente,veiculo,autorizacao,operador,login,seguros,precos,digest);
    }
}
