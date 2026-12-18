package com.evcharge.notification.config;

import com.evcharge.common.KafkaErrorHandlers;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.CommonErrorHandler;

@Configuration
public class KafkaConfig {

    // a message that cannot be processed (for example broken JSON) goes to <topic>.DLQ after 3 retries
    @Bean
    public CommonErrorHandler errorHandler(KafkaTemplate<String, String> kafka) {
        return KafkaErrorHandlers.withDeadLetterQueue(kafka);
    }
}
