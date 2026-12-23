package br.com.dgcar.os.adapter;

import javax.sql.DataSource;
import org.flywaydb.core.Flyway;

public final class MigracoesOs {
    private MigracoesOs() { }
    public static void aplicar(DataSource dataSource) {
        Flyway.configure().dataSource(dataSource).load().migrate();
    }
}
