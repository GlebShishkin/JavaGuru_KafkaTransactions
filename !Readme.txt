 JavaGuru: уроки 22-23 Kafka Transactions:
  показана методика, как в Kafka делать единую транзакцию при наличии нескольких консьюмеров и БД
 + хорошая статья по транзакционности https://habr.com/ru/articles/981188/

--------------------------------------------------------

TransferService - продьюсер, кот. помимо записи в топики сохраняет ещё данные в H2-бд
WithdrawalService - 1-ый консьюмер
mockservice - промежуточный сервис, к кот. обращаются по REST
DepositService - 2-ой консьюмер

При остановке "mockservice" возникает исключение в TransferServiceImpl.transfer() и транзакция откатывается.
В этом случае, WithdrawalService и DepositService не читают незакоммиченое сообщение из топиков (что видно в окне отладки консьюмеров),
Это происходит из-за:
 1) настройки в продьюсере spring.kafka.producer.properties.transactional.id, кот. включает режим транзакционности
    + a) над методом @Transactional (включает KafkaTransactionManager) - в случае только Kafka (урок 22)
    + b) над методом @Transactional (включает JpaTransactionManager) - в случае БД и Kafka (урок 23)
 2) настройки в консьюмере ISOLATION_LEVEL_CONFIG="read_committed" незакоммиченое сообщение не читается.

В тесте посылаем из Postman:
http://localhost:8087/transfers
{
  "senderId": "a123d",
  "recepientId": "2hweh",
  "amount": 240
}

ДОСТУП К БД:
http://localhost:8087/h2-console

ДОСТУП К Kafka-UI в Docker:
http://localhost:8086

--------------------------------------------------------
КОМПИЛЯЦИЯ
Исходник: https://github.com/AndreiBor/kafka-transactions/tree/initial

 Чтобы были видны финкции из модуля "core":
 1) сделать на "core" Maven -> Install
 2) Menu -> File -> Invalidate Cashes -> Ok