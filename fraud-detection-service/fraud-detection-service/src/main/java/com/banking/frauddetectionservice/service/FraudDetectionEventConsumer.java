package com.banking.frauddetectionservice.service;

import java.util.Map;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import com.banking.frauddetectionservice.enums.Topics;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
@RequiredArgsConstructor
public class FraudDetectionEventConsumer {
	private final FraudDetectionService fraudDetectionService;
	/*
	 * Listens to transaction.initiated topic Every transaction goes through fraud
	 * check before completing
	 * 
	 * @param payload
	 */

	@KafkaListener(topics = Topics.TRANSACTION_INITIATED_TOPIC)
	public void consumeTransactionInitiated(@Payload Map<String, Object> payload) {
		log.info("Received transaction for fraud check: {}", payload.get("transactionId"));
		try {
			fraudDetectionService.checkTransaction(payload);

		} catch (Exception e) {
			e.printStackTrace();
		}

	}

}
