package com.banking.frauddetectionservice.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.banking.frauddetectionservice.client.AccountServiceClient;
import com.banking.frauddetectionservice.enums.Message;
import com.banking.frauddetectionservice.model.FraudCheckResult;
import com.banking.frauddetectionservice.model.TransactionCleanEvent;
import com.banking.frauddetectionservice.model.VerificationEvent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class FraudDetectionService {
  private static final String VERIFICATION_REQUIRED_TOPIC = "verification.required";
  private static final String FRAUD_CHECK_CLEAN_RESULT_TOPIC = "fraud.check.clean";
  private final AccountServiceClient accountServiceClient;
  @Value("${fraud.max-transaction-per-minute}")
  private int maxTransactionPerMinute;
  @Value("${fraud.suspicious-amount-multiplier}")
  private double suspiciousAmountMultiplier;
  @Value("${fraud.max-balance-percentage}")
  private double maxBalancePercentage;
  private final KafkaTemplate<String, Object> kafkaTemplate;
  private final RedisTemplate<String, String> redisTemplate;

  public void checkTransaction(Map<String, Object> payload) {
    String transactionId = (String) payload.get("transactionId");
    String accountNumber = (String) payload.get("senderAccountNumber");
    BigDecimal amount = new BigDecimal(payload.get("amount").toString());

    // fetch real time balance from Account Service
    BigDecimal senderAccountBalance = accountServiceClient.getBalance(accountNumber);
    log.info("Checking transaction: {} account: {} amount: {} balance: {}", transactionId, accountNumber, amount,
        senderAccountBalance);
    FraudCheckResult result = performFraudChecks(accountNumber, amount, senderAccountBalance);
    if (result.isFraud()) {
      log.info("Suspicious activity detected - account: {} " + "reason: {} - requesting OTP verification",
          accountNumber, result.getReason());
      VerificationEvent verificationEvent = VerificationEvent.builder().transactionId(transactionId)
          .accountNumber(accountNumber).amount(amount).reason(result.getReason()).build();
      kafkaTemplate.send(VERIFICATION_REQUIRED_TOPIC, transactionId, verificationEvent);
    } else {
      // Transaction is clean
      log.info("Transaction clean");
      TransactionCleanEvent transactionCleanEvent = TransactionCleanEvent.builder().transactionId(transactionId)
          .fraud(false).build();
      kafkaTemplate.send(FRAUD_CHECK_CLEAN_RESULT_TOPIC, transactionId, transactionCleanEvent);

    }

  }

  private FraudCheckResult performFraudChecks(String accountNumber, BigDecimal amount,
      BigDecimal senderAccountBalance) {
    // Pattern 1: Velocity Check - Transaction made in 1 mint.
    if (isVelocityExceeded(accountNumber)) {
      return FraudCheckResult.builder().fraud(Message.TO_MANY_TRANSACTION.isFraud())
          .reason(Message.TO_MANY_TRANSACTION.getMeesage()).build();

    }

    /*
     * Pattern 2: Amount Check - If a customer suddenly makes a payment that is 5
     * times greater than their average transaction amount, the system flags it as
     * suspicious.
     */

    if (isAmountSuspicious(accountNumber, amount)) {
      return FraudCheckResult.builder().fraud(Message.UNUSUAL_TRANSACTION_AMOUNT.isFraud())
          .reason(Message.UNUSUAL_TRANSACTION_AMOUNT.getMeesage()).build();
    }

    // Pattern 3: Balance Check
    if (senderAccountBalance.compareTo(BigDecimal.ZERO) > 0 && isBalanceCheckFailed(senderAccountBalance, amount)) {
      return FraudCheckResult.builder().fraud(Message.TRANSACTION_AMOUNT_EXCEED.isFraud())
          .reason(Message.TRANSACTION_AMOUNT_EXCEED.getMeesage()).build();
    }

    return FraudCheckResult.builder().fraud(false).build();
  }

  private boolean isVelocityExceeded(String accountNumber) {
    String key = "fraud:velocity" + accountNumber;
    Long count = redisTemplate.opsForValue().increment(key);
    if (count != null && count == 1) {
      redisTemplate.expire(key, 60, TimeUnit.SECONDS);
    }
    log.info("Velocity check - account: {} count: {}/{}", accountNumber, count, maxTransactionPerMinute);
    return count != null && count > maxTransactionPerMinute;
  }

  private boolean isAmountSuspicious(String accountNumber, BigDecimal amount) {
    // average transaction
    String avgKey = "fraud:avg_amount" + accountNumber;
    String avgStr = redisTemplate.opsForValue().get(avgKey);
    if (avgStr == null) {
      redisTemplate.opsForValue().set(avgKey, amount.toString());
      return false;
    }
    BigDecimal avgAmount = new BigDecimal(avgStr);
    BigDecimal threshold = avgAmount.multiply(BigDecimal.valueOf(maxTransactionPerMinute));

    // Update running average
    BigDecimal newAvg = avgAmount.add(amount).divide(BigDecimal.valueOf(2), 2, RoundingMode.HALF_UP);
    redisTemplate.opsForValue().set(avgKey, newAvg.toString());
    log.info("Amount check - amount: {} threshold: {} suspicious: {}", amount, threshold,
        amount.compareTo(threshold) > 0);
    return amount.compareTo(threshold) > 0;
  }

  private boolean isBalanceCheckFailed(BigDecimal senderAccountBalance, BigDecimal amount) {
    BigDecimal maxAllowed = senderAccountBalance.multiply(BigDecimal.valueOf(maxBalancePercentage));
    log.info("Balance check - amount: {} maxAllowed: {} suspicious: {}", amount, maxAllowed,
        amount.compareTo(maxAllowed) > 0);
    return amount.compareTo(maxAllowed) > 0;
  }

}
