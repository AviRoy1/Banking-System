package com.banking.frauddetectionservice.client;

import com.banking.frauddetectionservice.dto.TransactionResponse;
import org.springframework.cloud.openfeign.FeignClient;
import org.springframework.stereotype.Service;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestParam;

import java.util.List;

@Service
@FeignClient(name="transaction-service", url="${transaction.service.url}")
public interface TransactionSerivceClient {

    @GetMapping("/api/v1/transactions/account/{accountNumber}/history")
    List<TransactionResponse> getTransactionHistoryWithLimit(@PathVariable String accountNumber, @RequestParam int limit);

}
