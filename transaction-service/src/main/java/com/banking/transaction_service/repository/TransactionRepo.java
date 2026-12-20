package com.banking.transaction_service.repository;

import com.banking.transaction_service.entity.Transaction;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import java.util.Arrays;
import java.util.List;

@Repository
public interface TransactionRepo extends JpaRepository<Transaction, String> {

    @Query(value = "select * from transactions where sender_account_number = :accountNumber order by created_at desc", nativeQuery = true)
    List<Transaction> findBySenderAccountNumber(String accountNumber);

    @Query(value = "select * from transactions where sender_account_number = :accountNumber order by created_at desc limit = :limit", nativeQuery = true)
    List<Transaction> findBySenderAccountNumberWithLimit(String accountNumber, int limit);
}
