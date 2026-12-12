package com.banking.transactionservice.service;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.banking.transactionservice.entity.Transaction;
import com.banking.transactionservice.enums.KafkaTopics;
import com.banking.transactionservice.enums.TransactionStatus;
import com.banking.transactionservice.event.VerificationEvent;
import com.banking.transactionservice.event.VerificationNotificationEvent;
import com.banking.transactionservice.exception.TransactionNotFoundException;
import com.banking.transactionservice.repository.TransactionRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Service
@Slf4j
@RequiredArgsConstructor
public class TransactionEventConsumer {
	private final TransactionRepository transactionRepository;
	private final RedisTemplate<String, String> redisTemplate;
	private final KafkaTemplate<String, Object> kafkaTemplate;
	private final TransactionService transactionService;
	@Value("${transaction.otp-expire-minutes}")
	private int otpExpireMinutes;

	/*
	 * Consume verification.required Generate OTP and ask user to verify
	 * 
	 * @param payload
	 */

	@KafkaListener(topics = KafkaTopics.VERIFICATION_REQUIRED_TOPIC)
	public void consumeVerificationRequired(@Payload Map<String, Object> payload) {
		try {
			VerificationEvent verificationEvent = VerificationEvent.builder()
					.transactionId(payload.get("transactionId").toString())
					.accountNumber(payload.get("accountNumber").toString())
					.amount(new BigDecimal(payload.get("amount").toString())).reason(payload.get("reason").toString())
					.build();
			log.info("Verification required - transaction: {} reason: {}", verificationEvent.getTransactionId(),
					verificationEvent.getReason());
			// checking into db
			Transaction transaction = transactionRepository.findById(verificationEvent.getTransactionId())
					.orElseThrow(() -> new TransactionNotFoundException(verificationEvent.getTransactionId()));

			// Idempotency check - check if already not processed or duplicate one
			if (!transaction.getStatus().equals(TransactionStatus.PROCESSING)) {
				// means already processed
				log.warn("Transaction {} not PROCESSING - skipping", verificationEvent.getTransactionId());
				return;
			}
			// Generate 6 digit otp
			String otp = String.format("%06d", (int) (Math.random() * 900000) + 100000);

			// Store otp in Redis - expires in 5 minutes
			String otpKey = "verification:otp" + verificationEvent.getTransactionId();
			redisTemplate.opsForValue().set(otpKey, otp, otpExpireMinutes, TimeUnit.MINUTES);
			// Save the deadline in the database
			LocalDateTime expiresAt = LocalDateTime.now().plusMinutes(otpExpireMinutes);
			transaction.setVerificationExpiresAt(expiresAt);
			// Update status
			transaction.setStatus(TransactionStatus.PENDING_VERIFICATION);
			transactionRepository.save(transaction);

			log.info("OTP generated for transaction: {} expires in {} min", verificationEvent.getTransactionId(),
					otpExpireMinutes);
			// Notify user
			VerificationNotificationEvent notificationEvent = VerificationNotificationEvent.builder()
					.accountNumber(verificationEvent.getAccountNumber()).amount(verificationEvent.getAmount()).otp(otp)
					.reason(verificationEvent.getReason()).transactionId(verificationEvent.getTransactionId()).build();
			kafkaTemplate.send(KafkaTopics.TRANSACTION_OTP_GENERATED_TOPIC, notificationEvent.getTransactionId(),
					notificationEvent);

		} catch (Exception e) {
			e.printStackTrace();
		}

	}

	@KafkaListener(topics = KafkaTopics.FRAUD_CLEAN_CHECK_TOPIC)
	public void consumeCheckCleanResult(@Payload Map<String, Object> payload) {
		try {
			String transactionId = (String) payload.get("transactionId");
			transactionService.processCleanResult(transactionId);

		} catch (Exception e) {
			log.error("Error processing fraud check result: {}", e.getMessage());

		}

	}

}
