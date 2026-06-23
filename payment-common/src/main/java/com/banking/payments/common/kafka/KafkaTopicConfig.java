package com.banking.payments.common.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

import java.util.List;

@Configuration
public class KafkaTopicConfig {

    @Bean
    List<NewTopic> paymentTopics() {
        return List.of(
                topic(PaymentTopics.INITIATED),
                topic(PaymentTopics.VALIDATED),
                topic(PaymentTopics.ENRICHED),
                topic(PaymentTopics.RISK_APPROVED),
                topic(PaymentTopics.ROUTED),
                topic(PaymentTopics.SETTLED),
                topic(PaymentTopics.NOTIFIED),
                topic(PaymentTopics.FAILED),
                topic(PaymentTopics.DLQ)
        );
    }

    private NewTopic topic(String name) {
        return TopicBuilder.name(name).partitions(12).replicas(1).compact().build();
    }
}
