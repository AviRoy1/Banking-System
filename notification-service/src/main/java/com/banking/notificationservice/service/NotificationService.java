package com.banking.notificationservice.service;

import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.math.BigDecimal;
import java.util.Map;

@Service
@Slf4j
public class NotificationService {

    @KafkaListener(topics = "transaction.otp.generated")
    public void consumeOtpGenerated(@Payload Map<String, Object> payload) {

        try {
            String transactionId = (String) payload.get("transactionId");
            String accountNumber = (String) payload.get("accountNumber");
            String reason = (String) payload.get("reason");
            String otp = (String) payload.get("otp");
            BigDecimal amount = new BigDecimal((String) payload.get("amount"));

            sendAlert(
                    accountNumber,
                    "TRANSACTION VERIFICATION REQUIRED",
                    String.format(
                            "Suspicious activity detected on your account. "+
                            "Reason: %s"+
                                    "A transaction of %s is pending verification."+
                                    "Your OTP is %s. Valid for 5 minutes."
                    )
            );
        } catch(Exception e) {
            log.error("Error to notify user: "+e.getMessage());
        }
    }

    private void sendAlert(String accountNumber, String transactionVerificationRequired, String format) {
    }

}

