package com.banking.accountservice.controller;

import java.math.BigDecimal;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.banking.accountservice.dto.AccountResponse;
import com.banking.accountservice.dto.CreateAccountRequest;
import com.banking.accountservice.service.AccountService;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;

@RestController
@RequiredArgsConstructor
@RequestMapping("/api/v1/accounts")
public class AccountController {
  private final AccountService accountService;

  /*
   * Account Creation Endpoint.
   */
  @PostMapping
  public ResponseEntity<AccountResponse> createAccount(@Valid @RequestBody CreateAccountRequest request) {
    return ResponseEntity.status(HttpStatus.CREATED).body(accountService.createAccount(request));

  }

  /* Get Account Details using accountNumber */

  @GetMapping("/{accountNumber}")
  public ResponseEntity<AccountResponse> getAccount(@PathVariable String accountNumber) {
    return ResponseEntity.ok(accountService.getAccount(accountNumber));
  }

  @GetMapping("/{accountNumber}/balance")
  public ResponseEntity<BigDecimal> getBalance(@PathVariable String accountNumber) {
    return ResponseEntity.ok(accountService.getBalance(accountNumber));

  }

  @PutMapping("{accountNumber}/block")
  public ResponseEntity<String> blockAccount(@PathVariable String accountNumber) {
    accountService.blockAccount(accountNumber);
    return ResponseEntity.ok("Account Blocked Successfully");
  }

  /*
   * SAGA STEP 1: Deduct Balance Called by Transaction Service when transfer is
   * initiated.
   */

  @PutMapping("{accountNumber}/deduct")
  public ResponseEntity<String> deductAmount(@PathVariable String accountNumber, @RequestParam BigDecimal amount) {
    accountService.deductBalance(accountNumber, amount);
    return ResponseEntity.ok("Amount Deducted Successfully");

  }

  /**
   * SAGA STEP 4: Compensating Transaction endpoint. Called by Transaction Service
   * in two scenarios: 1) Fraud Detected -> refund sender (undo step 1) 2)
   * Transaction Completed -> Credit receiver
   * 
   */

  @PutMapping("{accountNumber}/credit")
  public ResponseEntity<String> creditBalance(@PathVariable String accountNumber, @RequestParam BigDecimal amount) {
    accountService.creditBalance(accountNumber, amount);
    return ResponseEntity.ok("Amount Credited Successfully");

  }
}
