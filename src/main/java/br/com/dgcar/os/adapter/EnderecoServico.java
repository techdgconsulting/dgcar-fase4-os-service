package br.com.dgcar.os.adapter;

import java.net.URI;

/** Destino definido pela configuração da aplicação, nunca pela requisição. */
public final class EnderecoServico {
 private EnderecoServico() {}
 public static URI base(String texto) {
  URI uri=URI.create(texto);
  if (!("http".equals(uri.getScheme()) || "https".equals(uri.getScheme())) || uri.getHost()==null
      || uri.getPort()==0 || uri.getPort()>65535 || uri.getRawUserInfo()!=null || uri.getRawQuery()!=null
      || uri.getRawFragment()!=null || !(uri.getRawPath().isEmpty() || "/".equals(uri.getRawPath())))
   throw new IllegalArgumentException("Endereço de serviço inválido");
  return uri;
 }
}
