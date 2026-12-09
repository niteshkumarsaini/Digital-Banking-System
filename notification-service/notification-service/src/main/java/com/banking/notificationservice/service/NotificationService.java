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
			String transactionId = (String) payload.get("transactionId");
			String accountNumber = (String) payload.get("accountNumber");
			BigDecimal amount = new BigDecimal(payload.get("amount").toString());
			String reason = (String) payload.get("reason");
			String otp = (String) payload.get("otp");

			sendAlert("TRANSACTION VERIFICATION REQUIRED",
					String.format("Suspicious activity detected on your account." + "Reason: %s "
							+ "A transaction of %s is pending verification. " + "Your OTP is: %s. Valid for 5 minutes. "
							+ "If this wasn't you - ignore this message."));
		} catch (Exception e) {
			log.error("Error sending OTP notification: {}", e.getMessage());
		}

	}

	private void sendAlert(String subject, String message) {

	}

}
