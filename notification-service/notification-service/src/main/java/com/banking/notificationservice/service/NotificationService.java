package com.banking.notificationservice.service;

import java.math.BigDecimal;
import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
public class NotificationService {

	@KafkaListener(topics = "transaction.otp.generated", groupId = "")
	public void consumeOtpGenerated(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("accountNumber");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			String reason = (String) payload.get("reason");
			String otp = (String) payload.get("otp");

			sendAlert(accountNumber, "TRANSACTION VERIFICATION REQUIRED",
					String.format("Suspicious activity detected on your account." + "Reason: %s "
							+ "A transaction of %s is pending verification. " + "Your OTP is: %s. Valid for 5 minutes. "
							+ "If this wasn't you - ignore this message.", reason, amount, otp));
		} catch (Exception e) {
			log.error("Error sending OTP notification: {}", e.getMessage());
		}

	}

	private void sendAlert(String accountNumber, String subject, String message) {
		// logging
		log.info("-------------------------------------------------");
		log.info("Account: {}", accountNumber);
		log.info("Subject: {}", subject);
		log.info("Message: {}", message);
		log.info("-------------------------------------------------");

	}

	@KafkaListener(topics = "transaction.completed")
	public void consumeTransactionCompleted(@Payload Map<String, Object> payload) {
		try {
			String transactionId = (String) payload.get("transactionId");
			String senderAccountNumber = (String) payload.get("senderAccountNumber");
			String receiverAccountNumber = (String) payload.get("receiverAccountNumber");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			String description = (String) payload.get("description");

			// Debit alert
			sendAlert(senderAccountNumber, "DEBIT ALERT",
					String.format("%s debited from account %s", amount, senderAccountNumber));

			// Credit alert
			sendAlert(receiverAccountNumber, "CREDIT ALERT",
					String.format("%s credited to account %s", amount, receiverAccountNumber));

		} catch (Exception e) {
			log.error("Error sending transaction notification: {}", e.getMessage());

		}

	}

	@KafkaListener(topics = "fraud.detected")
	public void consumeFraudDetected(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("accountNumber");
			String reason = (String) payload.get("reason");
			sendAlert(accountNumber, "SUSPICIOUS ACTIVITY DETECTED",
					String.format(
							"Your account %s has been blocked." + "Reason: %s, Please contact your bank immediately",
							accountNumber, reason));

		} catch (Exception e) {
			log.error("Error sending fraud alert: {}", e.getMessage());

		}
	}

	@KafkaListener(topics = "transaction.refunded")
	public void consumeTransactionRefunded(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("senderAccountNumber");
			String reason = (String) payload.get("reason");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			sendAlert(accountNumber, "REFUND PROCESSED",
					String.format(
							"Your transction of %s was cancelled. Reason: %s and %s has been refunded to account %s",
							amount, reason, amount, accountNumber));

		} catch (Exception e) {
			log.error("Error sending refund notification: {}", e.getMessage());

		}
	}

	@KafkaListener(topics = "payment.completed")
	public void consumePaymentCompleted(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("accountNumber");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			sendAlert(accountNumber, "PAYMENT SUCCESFUL", String.format("Payment of %s completed. Razorpay ID: %s ",
					amount, payload.get("razorpayPaymentId")));
		}

		catch (Exception e) {
			log.error("Error sending payment notification: {}", e.getMessage());
		}

	}

	@KafkaListener(topics = "payment.failed")
	public void consumePaymentFailed(@Payload Map<String, Object> payload) {
		try {
			String accountNumber = (String) payload.get("accountNumber");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			sendAlert(accountNumber, "PAYMENT FAILEd", String
					.format("Payment of %s could not be processed. Please try again or contact support.", amount));
		}

		catch (Exception e) {
			log.error("Error sending payment failure notification: {}", e.getMessage());
		}

	}

}
