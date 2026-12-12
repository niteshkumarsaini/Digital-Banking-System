package com.banking.transactionservice.repository;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.enums.TransactionStatus;

@Repository
public interface TransactionRepository extends JpaRepository<Transaction, String> {
	public List<Transaction> findBySenderAccountNumberOrderByCreatedAtDesc(String accountNumber);

	List<Transaction> findAllByStatusAndVerificationExpiresAtLessThanEqual(TransactionStatus status,
			LocalDateTime expiryTime);

}
