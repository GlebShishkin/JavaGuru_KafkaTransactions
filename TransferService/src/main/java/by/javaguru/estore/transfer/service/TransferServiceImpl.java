package by.javaguru.estore.transfer.service;

import by.javaguru.estore.transfer.error.TransferServiceException;
import by.javaguru.estore.transfer.model.TransferRestModel;
import by.javaguru.estore.transfer.persistence.TransferEntity;
import by.javaguru.estore.transfer.persistence.TransferRepository;
import by.javaguru.payments.ws.core.events.DepositRequestedEvent;
import by.javaguru.payments.ws.core.events.WithdrawalRequestedEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.common.Uuid;
import org.springframework.beans.BeanUtils;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.client.RestTemplate;

@Slf4j
@Service
public class TransferServiceImpl implements TransferService {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final Environment environment;
    private final RestTemplate restTemplate;
    private final TransferRepository transferRepository;

    public TransferServiceImpl(KafkaTemplate<String, Object> kafkaTemplate, Environment environment, RestTemplate restTemplate, TransferRepository transferRepository) {
 //       log.info("############# 6) TransferServiceImpl: kafkaTemplate = " + kafkaTemplate.toString());
        this.kafkaTemplate = kafkaTemplate;
        this.environment = environment;
        this.restTemplate = restTemplate;
        this.transferRepository = transferRepository;
    }

    // 1) передача в топик "withdraw-money-topic" (снятие)
    // 2) Rest-вызов удаленного процесса (Mock)
    // 3) передача в топик "deposit-money-topic" (пополнение)
    @Override
    @Transactional(
            // value = "kafkaTransactionManager" - обеспечнивает транзакционность через @Bean KafkaTransactionManager
            // !!! данный способ обеспечивает только транзакционность для kafka но не для бд (см. уроки 22-23)!!!
 //           value = "kafkaTransactionManager",
            // value = "transactionManager" - обеспечнивает транзакционность через @Bean JpaTransactionManager
            // !!! данный способ обеспечивает транзакционность как для kafka, так и для Jpa (бд - см. урок 23)!!!
            value = "transactionManager"
//          rollbackFor = TransferServiceException.class
        )
    public boolean transfer(TransferRestModel transferRestModel) {

        // заводим event-ы для сохранения в топики
        WithdrawalRequestedEvent withdrawalEvent = new WithdrawalRequestedEvent(transferRestModel.getSenderId(),
                transferRestModel.getRecepientId(), transferRestModel.getAmount());
        DepositRequestedEvent depositEvent = new DepositRequestedEvent(transferRestModel.getSenderId(),
                transferRestModel.getRecepientId(), transferRestModel.getAmount());

        try {
            // заводим объект и сохраняем в бд
            TransferEntity transferEntity = new TransferEntity();
            BeanUtils.copyProperties(transferRestModel, transferEntity);    // упрощенный аналог маппера
            transferEntity.setTransferId(Uuid.randomUuid().toString());
            transferRepository.save(transferEntity);

            // 1) передача в топик "withdraw-money-topic" (снятие)
            kafkaTemplate.send(environment.getProperty("withdraw-money-topic", "withdraw-money-topic"),
                    withdrawalEvent);
            log.info("Sent event to withdrawal topic.");

            // 2) Rest-вызов удаленного сервиса (Mock)
            // Остановка этого сервиса иммитирует сбой транзакционности
            callRemoteServce();

            // 3) передача в топик "deposit-money-topic" (пополнение)
            kafkaTemplate.send(environment.getProperty("deposit-money-topic", "deposit-money-topic"), depositEvent);
            log.info("Sent event to deposit topic");

        } catch (Exception ex) {
            log.error(ex.getMessage(), ex);
            throw new TransferServiceException(ex);
        }

        return false;
    }

    // Rest-вызов удаленного сервиса (Mock)
    private ResponseEntity<String> callRemoteServce() throws Exception {
        String requestUrl = "http://localhost:8082/response/200";
        ResponseEntity<String> response = restTemplate.exchange(requestUrl, HttpMethod.GET, null, String.class);

        if (response.getStatusCode().value() == HttpStatus.SERVICE_UNAVAILABLE.value()) {
            throw new Exception("Destination Microservice not availble");
        }

        if (response.getStatusCode().value() == HttpStatus.OK.value()) {
            log.info("Received response from mock service: " + response.getBody());
        }
        return response;
    }
}
