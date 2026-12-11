package com.banking.accountservice.service;

import java.math.BigDecimal;
import java.security.SecureRandom;
import org.springframework.stereotype.Service;
import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.entity.Account;
import com.banking.accountservice.enums.AccountStatus;
import com.banking.accountservice.enums.AccountType;
import com.banking.accountservice.repository.AccountRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class AccountService {
  private final AccountRepository accountRepository;
  private final SecureRandom secureRandom = new SecureRandom();

  public AccountResponse createAccount(CreateAccountRequest request) {
    // Implementation for creating an account
    log.info("Creating account for: {}", request.getEmail());
    if (accountRepository.existsByEmail(request.getEmail())) {
      throw new RuntimeException("Account with this email already exists.");
    }

    // Logic to create and save the account
    Account account = Account.builder().accountHolderName(request.getAccountHolderName()).email(request.getEmail())
        .phone(request.getPhone()).accountType(request.getAccountType()).status(AccountStatus.ACTIVE)
        .balance(request.getInitialDeposit()).accountNumber(generateAccountNumber())
        .dailyTransactionLimit(request.getAccountType().equals(AccountType.SAVINGS) ? new BigDecimal("100000")
            : new BigDecimal("500000"))
        .build();
    log.info("Account created with account number: {}", account.getAccountNumber());
    Account savedAccount = accountRepository.save(account);
    log.info("Account saved successfully with ID: {}", savedAccount.getId());
    return mapToAccountResponse(savedAccount);

  }

  private String generateAccountNumber() {
    // Logic to generate a unique account number
    String accountNumber;
    do {
      // generate account
      long number = secureRandom.nextLong(1_000_000_000_000L);
      // means 12 digit number less than 13 digit number
      // convert to exact 12 digit if less than
      accountNumber = String.format("%012d", number);
    } while (accountRepository.existsByAccountNumber(accountNumber));
    return accountNumber;
  }

  private AccountResponse mapToAccountResponse(Account account) {
    return AccountResponse.builder().id(account.getId()).accountNumber(account.getAccountNumber())
        .accountHolderName(account.getAccountHolderName()).email(account.getEmail()).phone(account.getPhone())
        .accountType(account.getAccountType()).status(account.getStatus()).balance(account.getBalance())
        .dailyTransactionLimit(account.getDailyTransactionLimit()).createdAt(account.getCreatedAt()).build();
  }

  public AccountResponse getAccount(String accountNumber) {
    Account account = accountRepository.findByAccountNumber(accountNumber)
        .orElseThrow(() -> new RuntimeException("Account not found with account number: " + accountNumber));
    return mapToAccountResponse(account);
  }

  public BigDecimal getBalance(String accountNumber) {
    Account account = accountRepository.findByAccountNumber(accountNumber)
        .orElseThrow(() -> new RuntimeException("Account not found with account number: " + accountNumber));
    return account.getBalance();
  }

  public void blockAccount(String accountNumber) {
    Account account = accountRepository.findByAccountNumber(accountNumber)
        .orElseThrow(() -> new RuntimeException("Account not found with account number: " + accountNumber));
    log.info("Blocking account with account number: {}", accountNumber);
    account.setStatus(AccountStatus.BLOCKED);
    accountRepository.save(account);
    log.info("Account with account number {} has been blocked.", accountNumber);

  }

  public void deductBalance(String accountNumber, BigDecimal amount) {
    log.info("Deducting amount {} from account number: {}", amount, accountNumber);
    Account account = accountRepository.findByAccountNumber(accountNumber)
        .orElseThrow(() -> new RuntimeException("Account not found with account number: " + accountNumber));
    // check account is active or not
    log.info("Checking if account with account number {} is active.", accountNumber);
    if (account.getStatus() != AccountStatus.ACTIVE) {
      throw new RuntimeException("Account is not active. Cannot deduct balance.");
    }
    // check balance is sufficient or not
    if (account.getBalance().compareTo(amount) < 0) {
      throw new RuntimeException("Insufficient balance. Cannot deduct amount.");
    }
    log.info("Deducting amount {} from account number: {}", amount, accountNumber);
    account.setBalance(account.getBalance().subtract(amount));
    accountRepository.save(account);
    log.info("Amount {} deducted successfully from account number: {}", amount, accountNumber);
  }

  public void creditBalance(String accountNumber, BigDecimal amount) {
    log.info("Crediting amount {} to account number: {}", amount, accountNumber);
    Account account = accountRepository.findByAccountNumber(accountNumber)
        .orElseThrow(() -> new RuntimeException("Account not found with account number: " + accountNumber));
    account.setBalance(account.getBalance().add(amount));
    accountRepository.save(account);
    log.info("Amount {} credited successfully to account number: {}", amount, accountNumber);
  }
}
