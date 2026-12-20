package com.banking.transaction_service.service;

import com.banking.transaction_service.client.AccountServiceClient;
import com.banking.transaction_service.dto.TransactionResponse;
import com.banking.transaction_service.dto.TransferRequest;
import com.banking.transaction_service.entity.Transaction;
import com.banking.transaction_service.entity.TransactionStatus;
import com.banking.transaction_service.entity.TransactionType;
import com.banking.transaction_service.event.TransactionCompletedEvent;
import com.banking.transaction_service.event.TransactionInitiatedEvent;
import com.banking.transaction_service.repository.TransactionRepo;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionService {

    private final TransactionRepo transactionRepo;
    private final AccountServiceClient accountServiceClient;

    private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
    private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
    private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
    private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final RedisTemplate<String, String> redisTemplate;

    public TransactionResponse transfer(TransferRequest request) {

        log.info("SAGA START - transfer: {} -> {}, amount: {}", request.getSenderAccountNumber(), request.getReceiverAccountNumber(), request.getAmount());

        // SAGA STEP 1: deduct from sender
        accountServiceClient.deductBalance(request.getSenderAccountNumber(), request.getAmount());

        Transaction transaction = new Transaction();
        transaction.setSenderAccountNumber(request.getSenderAccountNumber());
        transaction.setReceiverAccountNumber(request.getReceiverAccountNumber());
        transaction.setAmount(request.getAmount());
        transaction.setDescription(request.getDescription());
        transaction.setType(TransactionType.TRANSFER);
        transaction.setStatus(TransactionStatus.PROCESSING);
        transaction.setReferenceNumber(UUID.randomUUID().toString());
        Transaction savedTransaction = transactionRepo.save(transaction);
        log.info("Transaction saved as processing. {}", savedTransaction.getId());

        // SAGA STEP 2: publish for fraud check
        TransactionInitiatedEvent event = new TransactionInitiatedEvent(
                savedTransaction.getId(),
                savedTransaction.getSenderAccountNumber(),
                savedTransaction.getReceiverAccountNumber(),
                savedTransaction.getAmount(),
                savedTransaction.getDescription()
        );

        kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, savedTransaction.getId(), event);
        log.info("SAGA STEP 2 - Transaction initiated event published: {}", savedTransaction.getId());
        
        return mapToResponse(savedTransaction);
    }

    private TransactionResponse mapToResponse(Transaction transaction) {
        return TransactionResponse.builder()
                .id(transaction.getId())
                .amount(transaction.getAmount())
                .description(transaction.getDescription())
                .senderAccountNumber(transaction.getSenderAccountNumber())
                .referenceNumber(transaction.getReferenceNumber())
                .receiverAccountNumber(transaction.getReceiverAccountNumber())
                .type(transaction.getType())
                .status(transaction.getStatus())
                .failureReason(transaction.getFailureReason())
                .createdAt(transaction.getCreatedAt())
                .completedAt(transaction.getCompletedAt())
                .build();
    }

    public TransactionResponse getTransaction(String transactionId) {
        return mapToResponse(transactionRepo.findById(transactionId).orElseThrow(() -> new RuntimeException("Transaction Not Found")));
    }

    public List<TransactionResponse> getTransactionHistory(String accountNumber) {
        return transactionRepo.findBySenderAccountNumber(accountNumber).stream().map(this::mapToResponse).toList();
    }

    public List<TransactionResponse> getTransactionHistoryWithLimit(String accountNumber, int limit) {
        return transactionRepo.findBySenderAccountNumberWithLimit(accountNumber, limit).stream().map(this::mapToResponse).toList();
    }

    public TransactionResponse verifyOtp(String transactionNumber, String otp) {
        log.info("OTP verification for the transaction: {}", transactionNumber);

        Transaction transaction = transactionRepo.findById(transactionNumber).orElseThrow(() -> new RuntimeException("Transaction not found."));

        String otpKey = "verification:otp"+transactionNumber;
        String storedOtp = redisTemplate.opsForValue().get(otpKey);

        if(storedOtp==null) {
            log.info("OTP expired for the transaction. {}", transactionNumber);
            compensateTransaction(transaction, "OTP expired - transaction cancelled and amount refunded.");
            return mapToResponse(transaction);
        }

        if(storedOtp!=otp) {
            log.info("Wrong OTP - blocked account and refunding. {}", transactionNumber);
            redisTemplate.delete(otpKey);
            blockAccountAndRefunded(transaction, "Wrong OTP entered - transaction cancelled and account blocked.");
            return mapToResponse(transaction);
        }

        log.info("OTP verified and completing transaction. {}", transactionNumber);
        redisTemplate.delete(otpKey);
        completeTransaction(transaction);
        return mapToResponse(transaction);
    }

    private void completeTransaction(Transaction transaction) {
        transaction.setStatus(TransactionStatus.COMPLETED);
        transaction.setCompletedAt(LocalDateTime.now());
        transactionRepo.save(transaction);

        TransactionCompletedEvent transactionCompletedEvent = new TransactionCompletedEvent(
                transaction.getId(),
                transaction.getSenderAccountNumber(),
                transaction.getReceiverAccountNumber(),
                transaction.getAmount(),
                transaction.getDescription()
        );
        kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transactionCompletedEvent.getTransactionId(), transactionCompletedEvent);
        log.info("SAGA COMPLETE - transaction completed. {}", transaction.getId());

    }

    private void blockAccountAndRefunded(Transaction transaction, String reason) {
        Map<String, Object> fraudEvent = new HashMap<>();
        fraudEvent.put("transactionId", transaction.getId());
        fraudEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        fraudEvent.put("amount", transaction.getAmount());
        fraudEvent.put("reason", reason);

        kafkaTemplate.send(FRAUD_DETECTED_TOPIC, transaction.getSenderAccountNumber(), fraudEvent);
        compensateTransaction(transaction, reason);
    }

    private void compensateTransaction(Transaction transaction, String reason) {
        accountServiceClient.creditBalance(transaction.getSenderAccountNumber(), transaction.getAmount());
        transaction.setStatus(TransactionStatus.FLAGGED);
        transaction.setFailureReason(reason);
        transactionRepo.save(transaction);

        // Notify user for refund.
        Map<String, Object> refundEvent = new HashMap<>();
        refundEvent.put("transactionId", transaction.getId());
        refundEvent.put("senderAccountNumber", transaction.getSenderAccountNumber());
        refundEvent.put("amount", transaction.getAmount());
        refundEvent.put("reason", reason);
        kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getSenderAccountNumber(), refundEvent);
    }
}
