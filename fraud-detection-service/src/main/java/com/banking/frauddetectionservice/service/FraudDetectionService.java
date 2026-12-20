package com.banking.frauddetectionservice.service;

import com.banking.frauddetectionservice.client.AccountServiceClient;
import com.banking.frauddetectionservice.client.TransactionSerivceClient;
import com.banking.frauddetectionservice.dto.TransactionResponse;
import com.banking.frauddetectionservice.model.FraudCheckResult;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@RequiredArgsConstructor
@Slf4j
public class FraudDetectionService {

    private final AccountServiceClient accountServiceClient;
    private final TransactionSerivceClient transactionSerivceClient;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;

    private static final String VERIFICATION_TOPIC = "verification.required";
    private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";

    @Value("${fraud.max-transaction-per-minute}")
    private int maxTransactionPerMinute;

    @Value("${fraud.max-balance-percentage")
    private double maxBalancePercentage;

    public void checkTransaction(Map<String, Object> payload) {
        String transactionId = (String) payload.get("transactionId");
        String accountNumber = (String) payload.get("senderAccountNumber");
        BigDecimal amount = new BigDecimal((String) payload.get("amount"));

        BigDecimal senderBalance = accountServiceClient.getBalance(accountNumber);

        log.info("Checking transaction: {}, account:{}, amount: {}, balance: {}",
                transactionId, accountNumber,amount,senderBalance);

        FraudCheckResult result = performFraudChecks(accountNumber, amount, senderBalance);

        if(result.isFraud()) {
            log.info("Suspicious activity detected - account: {}, reason: {}", accountNumber, result.getReason());

            Map<String, Object> verificationEvent = new HashMap<>();
            verificationEvent.put("accountNumber", accountNumber);
            verificationEvent.put("transactionId", transactionId);
            verificationEvent.put("amount", amount);
            verificationEvent.put("reason", result.getReason());

            kafkaTemplate.send(VERIFICATION_TOPIC, transactionId, verificationEvent);
        } else {
            log.info("Transaction clean. {}", transactionId);
            Map<String, Object> transactionCleanEvent = new HashMap<>();
            transactionCleanEvent.put("transactionId", transactionId);
            transactionCleanEvent.put("isFraud", false);
            transactionCleanEvent.put("reason", null);

            kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transactionId, transactionCleanEvent);
        }
    }

    private FraudCheckResult performFraudChecks(String accountNumber, BigDecimal amount, BigDecimal senderBalance) {

        // Pattern 1: Velocity check
        if(isVelocityExceeded(accountNumber)) {
            return new FraudCheckResult(true, "To many transaction in 60 seconds");
        }

        // Pattern 2: Amount check
        if(isAmountSuspicious(accountNumber, amount)) {
            return new FraudCheckResult(true, "Unusual transaction amount - exceed your average.");
        }

        // Pattern 3: Balance check
        if(senderBalance.compareTo(BigDecimal.ZERO) > 0 && isBalanceCheckFailed(senderBalance, amount, senderBalance)) {
            return new FraudCheckResult(true, "Transaction exceed 90% of account balance");
        }

        return new FraudCheckResult(false, null);
    }

    private boolean isBalanceCheckFailed(BigDecimal senderBalance, BigDecimal amount, BigDecimal senderBalance1) {
        BigDecimal maxAllow = senderBalance.multiply(BigDecimal.valueOf(maxBalancePercentage));
        return maxAllow.compareTo(amount)<=0;
    }

    private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
        List<TransactionResponse> transactionHistory = transactionSerivceClient.getTransactionHistoryWithLimit(accountNumber, 10);
        BigDecimal maxTransactionAmount=BigDecimal.ZERO, avgTransactionAmount=BigDecimal.ZERO;

        for(TransactionResponse oldTransaction : transactionHistory) {
            avgTransactionAmount = avgTransactionAmount.add(oldTransaction.getAmount());

            if(oldTransaction.getAmount().compareTo(maxTransactionAmount) > 0)
                maxTransactionAmount = oldTransaction.getAmount();
        }

        if(transactionHistory.isEmpty())
            return false;

        avgTransactionAmount = avgTransactionAmount.divide(BigDecimal.valueOf(transactionHistory.size()));

        return amount.compareTo(maxTransactionAmount)>0 && amount.compareTo(avgTransactionAmount.multiply(BigDecimal.valueOf(5))) >= 0;
    }

    private boolean isVelocityExceeded(String accountNumber) {
        String key = "fraud:velocity" + accountNumber;
        Long count = redisTemplate.opsForValue().increment(accountNumber);

        if(count!=null && count==1) {
            redisTemplate.expire(key, 60, TimeUnit.SECONDS);
        }

        log.info("Velocity check - account: {}, count: {}/{}", accountNumber, count, maxTransactionPerMinute);

        return count!=null && count>=maxTransactionPerMinute;
    }

}
