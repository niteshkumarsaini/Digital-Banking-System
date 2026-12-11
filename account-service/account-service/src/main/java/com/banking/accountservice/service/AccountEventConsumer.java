package com.banking.accountservice.service;

import java.math.BigDecimal;
import java.util.Map;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
@RequiredArgsConstructor
public class AccountEventConsumer {
  private final AccountService accountService;

  /*
   * transaction.completed event is consumed by this method to credit the receiver
   * account. Credits receiver account
   * 
   * @param payload - contains accountNumber and amount to be credited
   */

  @KafkaListener(topics = "transaction.completed")
  public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {
    try {
      String receiverAccountNumber = (String) payload.get("receiverAccountNumber");
      BigDecimal amount = new BigDecimal(payload.get("amount").toString());
      log.info("Creding account: {} amount: {}", receiverAccountNumber, amount);
      accountService.creditBalance(receiverAccountNumber, amount);
    } catch (Exception e) {
      e.printStackTrace();
    }

  }

  @KafkaListener(topics = "fraud.detected")
  public void consumeFraudDetected(@Payload Map<String, Object> payload) {
    try {
      String accountNumber = (String) payload.get("accountNumber");
      log.info("Fraud detected - blocking account: {}", accountNumber);
      accountService.blockAccount(accountNumber);
    } catch (Exception e) {
      log.error("Error blocking account: {}", e.getMessage());
      e.printStackTrace();
    }
  }
}
