package br.com.dgcar.os.domain;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Distribui as quantidades do diagnóstico entre fotografias de preço em ordem de registro. */
public final class DistribuicaoItensOrcamento {
    public record Referencia(String tipo,long id){
        public Referencia{if(!"PECA".equals(tipo)&&!"SERVICO".equals(tipo)||id<=0)throw new IllegalArgumentException("Referência inválida");}
    }
    public record Preco(String descricao,BigDecimal valor){
        public Preco{if(descricao==null||descricao.isBlank()||valor==null||valor.signum()<0)throw new IllegalArgumentException("Preço inválido");try{valor=valor.setScale(2,RoundingMode.UNNECESSARY);}catch(ArithmeticException e){throw new IllegalArgumentException("Preço inválido",e);}if(valor.precision()>15)throw new IllegalArgumentException("Preço inválido");}
    }
    public record Linha(Referencia referencia,int quantidade,Preco preco){
        public Linha{Objects.requireNonNull(referencia);Objects.requireNonNull(preco);if(quantidade<=0)throw new IllegalArgumentException("Quantidade inválida");}
    }
    private DistribuicaoItensOrcamento(){}

    /** Linhas anteriores devem ser fornecidas em ordem cronológica; o resultado preserva preços por linha. */
    public static List<Linha> distribuir(List<Linha> anteriores,Map<Referencia,Integer> diagnostico,Map<Referencia,Preco> precosAtuais){
        var registros=List.copyOf(anteriores);var quantidades=new LinkedHashMap<Referencia,Integer>();
        for(var entrada:Objects.requireNonNull(diagnostico).entrySet()){Objects.requireNonNull(entrada.getKey());if(entrada.getValue()==null||entrada.getValue()<=0)throw new IllegalArgumentException("Quantidade inválida");quantidades.put(entrada.getKey(),entrada.getValue());}
        Objects.requireNonNull(precosAtuais);var resultado=new ArrayList<Linha>();
        for(var linha:registros){var ref=linha.referencia();if(!quantidades.containsKey(ref)){adicionar(resultado,linha);continue;}int restante=quantidades.get(ref);if(restante>0){int usado=Math.min(restante,linha.quantidade());adicionar(resultado,new Linha(ref,usado,linha.preco()));quantidades.put(ref,restante-usado);}}
        for(var entrada:quantidades.entrySet())if(entrada.getValue()>0){var preco=precosAtuais.get(entrada.getKey());if(preco==null)throw new IllegalArgumentException("Preço atual indisponível");adicionar(resultado,new Linha(entrada.getKey(),entrada.getValue(),preco));}
        return List.copyOf(resultado);
    }
    private static void adicionar(ArrayList<Linha> resultado,Linha atual){if(!resultado.isEmpty()){var anterior=resultado.get(resultado.size()-1);if(anterior.referencia().equals(atual.referencia())&&anterior.preco().equals(atual.preco())){try{resultado.set(resultado.size()-1,new Linha(atual.referencia(),Math.addExact(anterior.quantidade(),atual.quantidade()),atual.preco()));return;}catch(ArithmeticException ex){throw new IllegalArgumentException("Quantidade inválida",ex);}}}resultado.add(atual);}
}
