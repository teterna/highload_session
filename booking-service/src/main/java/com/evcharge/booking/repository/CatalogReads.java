package com.evcharge.booking.repository;

import java.util.function.Function;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class CatalogReads {

    private final JdbcTemplate primary;
    private final JdbcTemplate replica;

    public CatalogReads(JdbcTemplate primary, @Qualifier("replicaJdbcTemplate") JdbcTemplate replica) {
        this.primary = primary;
        this.replica = replica;
    }

    public <T> T query(Function<JdbcTemplate, T> query) {
        try {
            return query.apply(replica);
        } catch (DataAccessResourceFailureException e) {
            return query.apply(primary);
        }
    }
}
