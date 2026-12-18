package com.evcharge.payment.config;

import com.evcharge.common.KafkaErrorHandlers;
import com.evcharge.common.OutboxPublisher;
import com.evcharge.common.OutboxRepository;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;

@Configuration
public class KafkaConfig {

    @Bean
    public OutboxRepository outboxRepository(JdbcTemplate jdbcTemplate) {
        return new OutboxRepository(jdbcTemplate);
    }

    @Bean
    public OutboxPublisher outboxPublisher(JdbcTemplate jdbcTemplate, KafkaTemplate<String, String> kafka) {
        return new OutboxPublisher(jdbcTemplate, kafka);
    }

    @Bean
    public CommonErrorHandler errorHandler(KafkaTemplate<String, String> kafka) {
        return KafkaErrorHandlers.withDeadLetterQueue(kafka);
    }
}
