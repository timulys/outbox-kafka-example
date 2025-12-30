package com.example.order.config;

import jakarta.persistence.EntityManagerFactory;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.orm.jpa.JpaTransactionManager;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.kafka.core.ProducerFactory;

@Configuration // 트랜잭션 매니저 설정
public class TransactionManagerConfig {

    @Bean
    @Primary
    public PlatformTransactionManager transactionManager(EntityManagerFactory entityManagerFactory) {
        // DB(JPA) 트랜잭션에 사용될 기본 트랜잭션 매니저 (서비스 로직 @Transactional)
        return new JpaTransactionManager(entityManagerFactory);
    }

    @Bean
    @Qualifier("kafkaTransactionManager")
    public KafkaTransactionManager<String, String> kafkaTransactionManager(
            ProducerFactory<String, String> producerFactory) {
        // KafkaTemplate의 executeInTransaction 시 사용
        return new KafkaTransactionManager<>(producerFactory);
    }
}

