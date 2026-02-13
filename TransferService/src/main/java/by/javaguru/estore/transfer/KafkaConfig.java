package by.javaguru.estore.transfer;

import jakarta.persistence.EntityManagerFactory;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.transaction.KafkaTransactionManager;
import org.springframework.orm.jpa.JpaTransactionManager;

import java.util.HashMap;
import java.util.Map;

@Slf4j
@Configuration
public class KafkaConfig {

    @Value("withdraw-money-topic")
    private String withdrawTopicName;

    @Value("deposit-money-topic")
    private String depositTopicName;

// !Документация: Параметр spring.kafka.producer.bootstrap-servers предназначен исключительно для переопределения глобального адреса для отправителя. Если глобальный адрес не задан, а специфичный не подхватывается, это может быть связано с тем, что ваша конфигурация ожидает spring.kafka.bootstrap-servers как обязательное поле для создания DefaultKafkaProducerFactory
//    @Value("${spring.kafka.producer.bootstrap-servers}")
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrapServers;

    @Value("${spring.kafka.producer.key-serializer}")
    private String keySerializer;

    @Value("${spring.kafka.producer.value-serializer}")
    private String valueSerializer;

    @Value("${spring.kafka.producer.acks}")
    private String acks;

    @Value("${spring.kafka.producer.properties.delivery.timeout.ms}")
    private String deliveryTimeout;

    @Value("${spring.kafka.producer.properties.linger.ms}")
    private String linger;

    @Value("${spring.kafka.producer.properties.request.timeout.ms}")
    private String requestTimeout;

    @Value("${spring.kafka.producer.properties.enable.idempotence}")
    private boolean idempotence;

    @Value("${spring.kafka.producer.properties.max.in.flight.requests.per.connection}")
    private int inflightRequests;

    @Value("${spring.kafka.producer.properties.transactional.id}")
    private String transactionalIdPerfix;

    public Map<String, Object> producerConfigs() {
        Map<String, Object> props = new HashMap<>();

        log.info("############# 1) producerConfigs: bootstrapServers = " + bootstrapServers);

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, keySerializer);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, valueSerializer);
        props.put(ProducerConfig.ACKS_CONFIG, acks);
        props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, deliveryTimeout);
        props.put(ProducerConfig.LINGER_MS_CONFIG, linger);
        props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, requestTimeout);

        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, idempotence);
        props.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, inflightRequests);

        // Уникальный идентификатор транзакционной записи. Обеспечивает атомарность: гарантию того,
        // что группа сообщений будет либо полностью записана, либо не записана.
        // Без установки этого параметра транзакционная отправка сообщений в Kafka невозможна. См. https://habr.com/ru/articles/981188/
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, transactionalIdPerfix);

        return props;
    }

    @Bean
    ProducerFactory<String, Object> producerFactory() {
        log.info("############# 2) producerFactory: producerConfigs = " + producerConfigs().toString());
        return new DefaultKafkaProducerFactory<>(producerConfigs());
    }

    @Bean
    KafkaTemplate<String, Object> kafkaTemplate(ProducerFactory<String, Object> producerFactory) {
        log.info("############# 3) kafkaTemplate: producerFactory = " + producerFactory().toString());
        return new KafkaTemplate<String, Object>(producerFactory);
    }

    // KafkaTransactionManager управляет Kafka-транзакциями в рамках "producerFactory", кот. ему подаем на вход
    @Bean
    KafkaTransactionManager<String, Object> kafkaTransactionManager(ProducerFactory<String, Object> producerFactory) {
        return new KafkaTransactionManager<>(producerFactory);
    }

    // JpaTransactionManager управляет Jpa и Kafka-транзакциями в рамках "producerFactory", кот. ему подаем на вход
    // Если нужны не только kafka-транзакции, но и Jpa, то нужно использовать этот менеджер - указывать его в @Transactional (урок 23)
    @Bean("transactionManager")
    JpaTransactionManager jpaTransactionManager(EntityManagerFactory entityManagerFactory) {
        return new JpaTransactionManager(entityManagerFactory);
    }

    // заведем топики
    @Bean
    NewTopic createWithdrawTopic() {
        log.info("############# 4) createWithdrawTopic");
        return TopicBuilder.name(withdrawTopicName).partitions(3).replicas(3).build();
    }

    @Bean
    NewTopic createDepositTopic() {
        log.info("############# 5) createDepositTopic");
        return TopicBuilder.name(depositTopicName).partitions(3).replicas(3).build();
    }
}