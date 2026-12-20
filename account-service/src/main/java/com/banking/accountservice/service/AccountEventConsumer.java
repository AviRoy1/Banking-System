package com.banking.accountservice.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountEventConsumer {

    private final AccountService accountService;

    @KafkaListener(topics = "transaction.completed")
    public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {

        try {
            String accountNumber = (String) payload.get("receiverAccountNumber");
            BigDecimal amount = new BigDecimal((String) payload.get("amount"));

            accountService.creditBalance(accountNumber, amount);
        } catch(Exception e) {
            log.error("Error crediting account: {}", e.getMessage());
        }
    }

    @KafkaListener(topics = "fraud.detected")
    public void consumeFraudDetected(@Payload Map<String, Object> payload) {
        try {
            String accountNumber = (String) payload.get("accountNumber");
            accountService.blockAccount(accountNumber);
        } catch(Exception e) {
            log.error("Error blocking account: {}", e.getMessage());
        }
    }

}
