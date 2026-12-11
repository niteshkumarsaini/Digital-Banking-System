package com.banking.transactionservice.repository;

import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.banking.transactionservice.entity.Transaction;

@Repository
public interface TransactionRepository extends JpaRepository<Transaction, String> {
  public List<Transaction>findBySenderAccountNumberOrderByCreatedAtDesc(String accountNumber);
  

}
