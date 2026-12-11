package com.banking.transactionservice.service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.stream.Collectors;

import org.jspecify.annotations.Nullable;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.banking.transactionservice.client.AccountServiceClient;
import com.banking.transactionservice.dto.TransactionResponse;
import com.banking.transactionservice.dto.TransferRequest;
import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.enums.TransactionStatus;
import com.banking.transactionservice.enums.TransactionType;
import com.banking.transactionservice.event.FraudDetectedEvent;
import com.banking.transactionservice.event.RefundNotificationEvent;
import com.banking.transactionservice.event.TransactionCompletedEvent;
import com.banking.transactionservice.event.TransactionInitiatedEvent;
import com.banking.transactionservice.repository.TransactionRepository;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@RequiredArgsConstructor
@Slf4j
public class TransactionService {
  private final TransactionRepository transactionRepository;
  private static final String TRANSACTION_INITIATED_TOPIC = "transaction.initiated";
  private static final String TRANSACTION_COMPLETED_TOPIC = "transaction.completed";
  private static final String TRANSACTION_REFUNDED_TOPIC = "transaction.refunded";
  private static final String FRAUD_DETECTED_TOPIC = "fraud.detected";
  private final AccountServiceClient accountServiceClient;
  private final KafkaTemplate<String, Object> kafkaTemplate;
  private final RedisTemplate<String, String> redisTemplate;

  /*
   * SAGA STEP-1 Inititate transfer Deducts from sender via feign Saves
   * transaction as PROCESSING Publish event to kafka for fraud check Returns.
   * 
   * @param request
   * 
   * @return
   */

  public TransactionResponse transfer(TransferRequest request) {
    log.info("SAGA START - Transfer: {} -> {} amount: {}", request.getSenderAccountNumber(),
        request.getReceiverAccountNumber(), request.getAmount());
    accountServiceClient.deductBalance(request.getSenderAccountNumber(), request.getAmount());
    log.info("Amount {} Rs debited from the account {}", request.getAmount(), request.getSenderAccountNumber());
    Transaction transaction = Transaction.builder().senderAccountNumber(request.getSenderAccountNumber())
        .amount(request.getAmount()).description(request.getDescription())
        .receiverAccountNumber(request.getReceiverAccountNumber()).status(TransactionStatus.PENDING)
        .transactionType(TransactionType.TRANSFER).referenceNumber(UUID.randomUUID().toString()).build();
    Transaction savedTransaction = transactionRepository.save(transaction);
    log.info("Transaction Saved as PROCESSING: {}", savedTransaction.getId());
    // SAGA STEP-2 Publish event for fraud check.
    TransactionInitiatedEvent event = TransactionInitiatedEvent.builder().amount(savedTransaction.getAmount())
        .senderAccountNumber(savedTransaction.getSenderAccountNumber())
        .receiverAccountNumber(savedTransaction.getReceiverAccountNumber())
        .transactionId(savedTransaction.getId()).description(savedTransaction.getDescription()).build();
    kafkaTemplate.send(TRANSACTION_INITIATED_TOPIC, savedTransaction.getId(), event);
    log.info("SAGA STEP-2 - TransactionInitiatedEvent published: {}", savedTransaction.getId());
    return mapToTransactionResponse(savedTransaction);
  }

  public TransactionResponse getTransactionDetails(String transactionId) {
    return mapToTransactionResponse(transactionRepository.findById(transactionId)
        .orElseThrow(() -> new RuntimeException("Transaction Not Found: " + transactionId)));
  }

  public List<TransactionResponse> getTransactionHistory(String accountNumber) {
    return this.transactionRepository.findBySenderAccountNumberOrderByCreatedAtDesc(accountNumber).stream()
        .map(this::mapToTransactionResponse).collect(Collectors.toList());

  }

  public TransactionResponse verifyOTP(String transactionId, String otp) {
    log.info("OTP verification for the transaction: {}", transactionId);
    Transaction transaction = transactionRepository.findById(transactionId)
        .orElseThrow(() -> new RuntimeException("Transaction not found " + transactionId));
    String otpKey = "verification:otp" + transactionId;
    String storedOtp = redisTemplate.opsForValue().get(otpKey);
    if (storedOtp == null) {
      // OTP EXPIRED
      log.warn("OTP expired for the transaction: {}", transactionId);
      compensateTransaction(transaction, "OTP expired - transaction cancelled and amount refunded");
      return mapToTransactionResponse(transaction);
    }

    // Wrong otp entered
    if (!storedOtp.equals(otp)) {
      // BLOCK ACCOUNT AND REFUND
      log.warn("Wrong OTP - blocking account and refunding: {}", transactionId);
      // deleting stored otp
      redisTemplate.delete(otpKey);
      blockAccountAndCompensate(transaction,
          "Wrong OTP entered - transaction cancelled, " + "account blocked for security");
      return mapToTransactionResponse(transaction);
    }
    return null;
  }

  private void compensateTransaction(Transaction transaction, String reason) {

    log.warn("SAGA COMPENSATE - refunding: {} amount: {}", transaction.getId(), transaction.getAmount());
    // Credit money back to sender synchronously
    accountServiceClient.creditBalance(transaction.getSenderAccountNumber(), transaction.getAmount());
    transaction.setStatus(TransactionStatus.FLAGGED);
    transaction
        .setFailureReason(reason + " - SAGA Compensation executed, amount refunded at " + LocalDateTime.now());
    transactionRepository.save(transaction);

    // Publish refund event - Notification service will alert user
    RefundNotificationEvent refundEvent = RefundNotificationEvent.builder().transactionId(transaction.getId())
        .senderAccountNumber(transaction.getSenderAccountNumber()).amount(transaction.getAmount())
        .reason(reason).build();
    kafkaTemplate.send(TRANSACTION_REFUNDED_TOPIC, transaction.getId(), refundEvent);
    log.info("SAGA COMPENSATION COMPLETE - {} refunded to {}", transaction.getAmount(),
        transaction.getSenderAccountNumber());

  }

  private void blockAccountAndCompensate(Transaction transaction, String reason) {
    // Publish fraud.detected -> Account Service will block account
    FraudDetectedEvent fraudEvent = FraudDetectedEvent.builder().transactionId(transaction.getId())
        .accountNumber(transaction.getSenderAccountNumber()).reason(reason).build();
    kafkaTemplate.send(FRAUD_DETECTED_TOPIC, fraudEvent.getTransactionId(), fraudEvent);
    log.warn("fraud.detected published - account: {} will be blocked, Kindly contact to the bank",
        fraudEvent.getAccountNumber());
    // SAGA compensation - refund sender
    compensateTransaction(transaction, reason);
  }

  private TransactionResponse mapToTransactionResponse(Transaction transaction) {
    return TransactionResponse.builder().amount(transaction.getAmount()).createdAt(transaction.getCreatedAt())
        .description(transaction.getDescription()).id(transaction.getId())
        .receiverAccountNumber(transaction.getReceiverAccountNumber())
        .referenceNumber(transaction.getReferenceNumber())
        .senderAccountNumber(transaction.getSenderAccountNumber()).status(transaction.getStatus())
        .completedAt(transaction.getCompletedAt()).failureReason(transaction.getFailureReason())
        .transactionType(transaction.getTransactionType()).build();
  }

  private void completeTransaction(Transaction transaction) {
    // complete transaction
    transaction.setStatus(TransactionStatus.COMPLETED);
    transaction.setCompletedAt(LocalDateTime.now());
    transactionRepository.save(transaction);
    // create and publish transaction.completed event
    TransactionCompletedEvent completeEvent = TransactionCompletedEvent.builder().transactionId(transaction.getId())
        .senderAccountNumber(transaction.getSenderAccountNumber())
        .receiverAccountNumber(transaction.getReceiverAccountNumber()).amount(transaction.getAmount())
        .description(transaction.getDescription()).build();
    kafkaTemplate.send(TRANSACTION_COMPLETED_TOPIC, transaction.getId(), completeEvent);
    log.info("SAGA COMPLETE - Transaction: {} completed", transaction.getId());
  }

  public void processCleanResult(String transactionId) {
    // fetch transaction
    Transaction transaction = transactionRepository.findById(transactionId)
        .orElseThrow(() -> new RuntimeException("Transaction not found: " + transactionId));

    // Idempotency check
    if (transaction.getStatus() != TransactionStatus.PROCESSING) {
      // transaction either already processed or failed
      log.warn("Transaction {} not PROCESSING - skipping", transactionId);
      return;
    }

    // complete transaction
    completeTransaction(transaction);

  }
}
