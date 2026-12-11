package com.banking.transactionservice.controller;

import java.util.List;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.service.TransactionService;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@RestController
@RequestMapping("/api/v1  ransactions")
@Slf4j
@RequiredArgsConstructor
public class TransactionController {
  private final TransactionService transactionService;

  @PostMapping("  ransfer")
  public ResponseEntity<TransactionResponse> transfer(@Valid @RequestBody TransferRequest request) {
    return ResponseEntity.status(HttpStatus.CREATED).body(transactionService.transfer(request));

  }

  @GetMapping("/{transactionId}")
  public ResponseEntity<TransactionResponse> getTransactionDetails(@PathVariable String transactionId) {
    return ResponseEntity.ok(transactionService.getTransactionDetails(transactionId));
  }

  @GetMapping("/account/{accountNumber}")
  public ResponseEntity<List<TransactionResponse>> getTransactionsByAccountNumber(
      @PathVariable String accountNumber) {
    return ResponseEntity.ok(transactionService.getTransactionHistory(accountNumber));
  }

  @PostMapping("/{transactionId}/verify")
  public ResponseEntity<TransactionResponse> verifyOTP(@PathVariable String transactionId, @RequestParam String otp) {
    log.info("Verifying OTP for transactionId: {} with otp: {}", transactionId, otp);
    return ResponseEntity.ok(transactionService.verifyOTP(transactionId, otp));
  }

}
