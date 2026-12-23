package br.com.dgcar.os.adapter;

import br.com.dgcar.os.application.AberturaOsService;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.security.MessageDigest;
import java.sql.SQLException;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

/** Coordena chamadas preparatórias e abertura local. */
public final class CoordenadorAberturaCompleta {
    @FunctionalInterface public interface ConsultaCatalog { List<AberturaOsService.PrecoInicial> consultar(List<AberturaOsService.ItemInicial> itens,String autorizacao); }
    @FunctionalInterface public interface ConsultaCustomer { LocalizadorCadastroCustomer.Identificadores localizar(LocalizadorCadastroCustomer.Cliente cliente,LocalizadorCadastroCustomer.Veiculo veiculo,String autorizacao); }
    public record Requisicao(LocalizadorCadastroCustomer.Cliente cliente,LocalizadorCadastroCustomer.Veiculo veiculo,List<AberturaOsService.ItemInicial> itens){
        public Requisicao{Objects.requireNonNull(cliente);Objects.requireNonNull(veiculo);itens=List.copyOf(itens);}
    }
    private final AberturaOsService abertura;private final ConsultaCatalog catalog;private final ConsultaCustomer customer;
    public CoordenadorAberturaCompleta(AberturaOsService abertura,ConsultaCatalog catalog,ConsultaCustomer customer){this.abertura=Objects.requireNonNull(abertura);this.catalog=Objects.requireNonNull(catalog);this.customer=Objects.requireNonNull(customer);}
    public AberturaOsService.Resultado abrir(UUID chave,Requisicao requisicao,String autorizacao,UUID operador,String login)throws SQLException{
        Objects.requireNonNull(chave);Objects.requireNonNull(requisicao);Objects.requireNonNull(operador);
        if(autorizacao==null||!autorizacao.startsWith("Bearer "))throw new IllegalArgumentException("Autorização inválida");
        byte[] digest=digest(requisicao);abertura.vincularAberturaCompleta(chave,digest);
        var existente=abertura.consultarResultadoCompleta(chave,digest);if(existente!=null)return existente;
        var precos=abertura.consultarPrecosPreparados(chave,digest);
        if(precos==null)precos=abertura.registrarPrecosPreparados(chave,digest,requisicao.itens(),catalog.consultar(requisicao.itens(),autorizacao));
        var ids=customer.localizar(requisicao.cliente(),requisicao.veiculo(),autorizacao);
        return abertura.abrirCompleta(chave,ids.clienteId(),ids.veiculoId(),autorizacao,operador,login,requisicao.itens(),precos,digest);
    }
    private static byte[] digest(Requisicao requisicao){
        try{return MessageDigest.getInstance("SHA-256").digest(new ObjectMapper().writeValueAsBytes(requisicao));}
        catch(java.security.NoSuchAlgorithmException|com.fasterxml.jackson.core.JsonProcessingException ex){throw new IllegalStateException("Não foi possível identificar a requisição",ex);}
    }
}
