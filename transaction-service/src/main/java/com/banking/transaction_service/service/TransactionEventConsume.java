package com.banking.transaction_service.service;

import com.banking.transaction_service.entity.Transaction;
import com.banking.transaction_service.entity.TransactionStatus;
import com.banking.transaction_service.repository.TransactionRepo;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsume {

    private final TransactionRepo transactionRepo;
    private final RedisTemplate<String, String> redisTemplate;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    private static final String OPT_GENERATE_TOPIC="transaction.otp.generated";

    private static final long OTP_EXPIRY_MINUTE = 5;

    @KafkaListener(topics = "verification.required")
    public void consumeVerificationRequired(@Payload Map<String, Object> payload) {
        try {

            String transactionId = (String) payload.get("transactionId");
            String accountNumber = (String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");
            BigDecimal amount = BigDecimal.valueOf(Long.parseLong((String) payload.get("amount")));

            log.info("Verification required. transactionID: {}, reason: {}", transactionId, reason);

            Transaction transaction = transactionRepo.findById(transactionId)
                    .orElseThrow(() -> new RuntimeException("Transaction not found with id: "+transactionId));

            if(transaction.getStatus() != TransactionStatus.PROCESSING) {
                log.warn("Transaction {} is not processing, so skipping form verification.",transactionId);
            }

            String otp = String.format("%06d", (int) (Math.random()*900000)+100000);

            //store otp in redis - expires 5 min
            String key = "verification:otp"+transactionId;
            redisTemplate.opsForValue().set(key, otp, OTP_EXPIRY_MINUTE, TimeUnit.MINUTES);
            transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
            transactionRepo.save(transaction);

            log.info("OTP generate for verification for: {}", transactionId);

            //  Notify User
            Map<String, Object> notifyUserMap = new HashMap<>();
            notifyUserMap.put("transactionId", transactionId);
            notifyUserMap.put("accountNumber", accountNumber);
            notifyUserMap.put("amount", amount);
            notifyUserMap.put("reason", reason);
            notifyUserMap.put("otp", otp);
            kafkaTemplate.send(OPT_GENERATE_TOPIC, transactionId, notifyUserMap);

        } catch(Exception e) {
            log.error("Error handling verification required: {}" , e.getMessage());
        }
    }

}
