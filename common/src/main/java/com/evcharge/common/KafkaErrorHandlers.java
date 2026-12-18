package com.evcharge.common;

import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

public final class KafkaErrorHandlers {

    private KafkaErrorHandlers() {
    }

    /**
     * If a listener throws an exception: retry 3 more times with 1 second pause.
     * If it still fails, the message is copied to the topic "<original topic>.DLQ" (dead letter queue)
     * and the consumer continues with the next message, so one bad message does not block the topic.
     */
    public static DefaultErrorHandler withDeadLetterQueue(KafkaTemplate<String, String> kafka) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafka,
                (record, exception) -> new TopicPartition(record.topic() + ".DLQ", -1));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 3));
    }
}
