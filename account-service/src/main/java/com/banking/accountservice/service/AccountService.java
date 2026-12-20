package com.banking.accountservice.service;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.entity.AccountStatus;
import com.banking.accountservice.entity.AccountType;
import com.banking.accountservice.repository.AccountRepository;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.jspecify.annotations.Nullable;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.security.SecureRandom;
import java.util.Optional;

@Service
@Slf4j
@RequiredArgsConstructor
public class AccountService {

    private final AccountRepository accountRepository;
    private final SecureRandom secureRandom = new SecureRandom();


    public AccountResponse createAccount(@Valid CreateAccountRequest accountRequest) {
        log.info("Creating account for: {}", accountRequest.getEmail());

        Optional<Account> existingAccount = accountRepository.findByEmail(accountRequest.getEmail());
        if(existingAccount.isPresent())
            throw new RuntimeException("Account already exists for email");

        Account account = new Account();
        account.setAccountHolderName(accountRequest.getAccountHolderName());
        account.setEmail(accountRequest.getEmail());
        account.setPhone(accountRequest.getPhone());
        account.setAccountType(accountRequest.getAccountType());
        account.setStatus(AccountStatus.ACTIVE);
        account.setBalance(accountRequest.getInitialDeposit());
        account.setAccountNumber(generateAccountNumber());
        account.setDailyTransactionLimit(
                accountRequest.getAccountType().equals(AccountType.SAVINGS) ? new BigDecimal(100000) : new BigDecimal(50000)
        );
        accountRepository.save(account);
        return mapToAccountResponse(account);
    }

    private String generateAccountNumber() {
        String accountNumber;
        do {
            long number = secureRandom.nextLong(1_000_000_000_000L);
            accountNumber = String.format("%012d", number);
        } while(accountRepository.existsByAccountNumber(accountNumber));
        return accountNumber;
    }

    private AccountResponse mapToAccountResponse(Account account) {
        AccountResponse response = new AccountResponse();
        response.setAccountNumber(account.getAccountNumber());
        response.setId(account.getId());
        response.setAccountType(account.getAccountType());
        response.setStatus(account.getStatus());
        response.setBalance(account.getBalance());
        response.setPhone(account.getPhone());
        response.setEmail(account.getEmail());
        response.setAccountHolderName(account.getAccountHolderName());
        response.setCreatedAt(account.getCreatedAt());
        return response;
    }

    public AccountResponse getAccount(String accountNumber) {
        Account account = accountRepository.findByAccountNumber(accountNumber).orElseThrow(() -> new RuntimeException("Account number does not exist."));

        return mapToAccountResponse(account);
    }

    public BigDecimal getBalance(String accountNumber) {
        Account account = accountRepository.findByAccountNumber(accountNumber).orElseThrow(() -> new RuntimeException("Account number does not exist."));

        return account.getBalance();
    }

    public void blockAccount(String accountNumber) {
        log.info("blocking the account: {}", accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber).orElseThrow(() -> new RuntimeException("Account number does not exist."));
        account.setStatus(AccountStatus.BLOCKED);
        accountRepository.save(account);
    }

    @Transactional
    public void deductBalance(String accountNumber, BigDecimal amount) {

        log.info("deducting balance: {} from account: {}", amount, accountNumber);
        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account number does not exist."));

        if(!account.getStatus().equals(AccountStatus.ACTIVE)) {
            throw new RuntimeException("Account is not active. "+accountNumber);
        }

        if(account.getBalance().compareTo(amount) < 0) {
            throw new RuntimeException("Insufficient balace for this transaction. "+accountNumber);
        }

        account.setBalance(account.getBalance().subtract(amount));
        accountRepository.save(account);
        log.info("Balance updated.");
    }

    public void creditBalance(String accountNumber, BigDecimal amount) {

        log.info("crediting balance: {} from account: {}", amount, accountNumber);

        Account account = accountRepository.findByAccountNumber(accountNumber)
                .orElseThrow(() -> new RuntimeException("Account number does not exist."));

        account.setBalance(account.getBalance().add(amount));
        accountRepository.save(account);
        log.info("Balance updated.");
    }
}
