package com.banking.notificationservice.service;

import java.math.BigDecimal;
import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.banking.notificationservice.constant.KafkaTopics;
import com.banking.notificationservice.constant.Messages;
import com.banking.notificationservice.event.EmailEvent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class NotificationService {
	private final KafkaTemplate<String, Object> kafkaTemplate;

	@KafkaListener(topics = KafkaTopics.TRANSACTION_OTP_GENERATED)
	public void consumeOtpGenerated(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("accountNumber");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			String reason = (String) payload.get("reason");
			String otp = (String) payload.get("otp");

			sendAlertTransactionAlert(accountNumber, Messages.TRANSACTION_VERIFICATION_REQUIRED.getSubject(),
					String.format(Messages.TRANSACTION_VERIFICATION_REQUIRED.getMessage(),reason, amount, otp));
		} catch (Exception e) {
			log.error("Error sending OTP notification: {}", e.getMessage());
		}

	}

	public void sendAlertTransactionAlert(String accountNumber, String subject, String message) {
		EmailEvent event = EmailEvent.builder().accountNumber(accountNumber).subject(subject).message(message).build();
		kafkaTemplate.send(KafkaTopics.TRANSACTION_MAIL_NOTIFICATION, accountNumber, event);

	}

	public void sendPaymentAlert(String accountNumber, String subject, String message, String email) {
		EmailEvent event = EmailEvent.builder().accountNumber(accountNumber).subject(subject).message(message).build();
		kafkaTemplate.send(KafkaTopics.PAYMENT_MAIL_NOTIFICATION, accountNumber, event);

	}

	@KafkaListener(topics = KafkaTopics.TRANSACTION_COMPLETED)
	public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {
		try {
			String transactionId = (String) payload.get("transactionId");
			String senderAccountNumber = (String) payload.get("senderAccountNumber");
			String receiverAccountNumber = (String) payload.get("receiverAccountNumber");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			String description = (String) payload.get("description");

			// Debit alert
			sendAlertTransactionAlert(senderAccountNumber, Messages.PAYMENT_DEBIT_ALERT.getSubject(),
					String.format(Messages.PAYMENT_DEBIT_ALERT.getMessage(), amount, senderAccountNumber));

			// Credit alert
			sendAlertTransactionAlert(receiverAccountNumber, Messages.PAYMENT_CREDIT_ALERT.getSubject(),
					String.format(Messages.PAYMENT_CREDIT_ALERT.getMessage(), amount, receiverAccountNumber));

		} catch (Exception e) {
			log.error("Error sending transaction notification: {}", e.getMessage());

		}

	}

	@KafkaListener(topics = KafkaTopics.FRAUD_DETECTED)
	public void consumeFraudDetected(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("accountNumber");
			String reason = (String) payload.get("reason");
			sendAlertTransactionAlert(accountNumber, Messages.SUSPICIOUS_ACTIVITY_DETECTED.getSubject(),
					String.format(Messages.SUSPICIOUS_ACTIVITY_DETECTED.getMessage(), accountNumber, reason));

		} catch (Exception e) {
			log.error("Error sending fraud alert: {}", e.getMessage());

		}
	}

	@KafkaListener(topics = KafkaTopics.TRANSACTION_REFUNDED)
	public void consumeTransactionRefunded(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("senderAccountNumber");
			String reason = (String) payload.get("reason");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			sendAlertTransactionAlert(accountNumber, Messages.REFUND_PROCESSED.getSubject(),
					String.format(Messages.REFUND_PROCESSED.getMessage(), amount, reason, amount, accountNumber));

		} catch (Exception e) {
			log.error("Error sending refund notification: {}", e.getMessage());

		}
	}

	@KafkaListener(topics = KafkaTopics.PAYMENT_COMPLETED)
	public void consumePaymentCompleted(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("accountNumber");
			String email = (String) payload.get("email");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			sendPaymentAlert(accountNumber, Messages.PAYMENT_SUCCESSFUL.getSubject(),
					String.format(Messages.PAYMENT_SUCCESSFUL.getMessage(), amount, payload.get("razorpayPaymentId")),
					email);
		}

		catch (Exception e) {
			log.error("Error sending payment notification: {}", e.getMessage());
		}

	}

	@KafkaListener(topics = KafkaTopics.PAYMENT_FAILED)
	public void consumePaymentFailed(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("accountNumber");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			String email = (String) payload.get("email");
			sendPaymentAlert(accountNumber, Messages.FAILED_PAYMENT.getSubject(),
					String.format(Messages.FAILED_PAYMENT.getMessage(), amount), email);
		}

		catch (Exception e) {
			log.error("Error sending payment failure notification: {}", e.getMessage());
		}

	}

}
