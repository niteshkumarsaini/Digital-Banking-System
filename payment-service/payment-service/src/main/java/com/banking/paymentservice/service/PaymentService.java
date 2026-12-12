package com.banking.paymentservice.service;

import java.math.BigDecimal;
import com.razorpay.Utils;
import java.util.Map;
import java.util.UUID;

import org.json.JSONObject;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import com.banking.paymentservice.constant.KafkaTopics;
import com.banking.paymentservice.constant.PaymentMessage;
import com.banking.paymentservice.dto.CreatePaymentRequest;
import com.banking.paymentservice.dto.PaymentOrderResponse;
import com.banking.paymentservice.entity.Payment;
import com.banking.paymentservice.enums.PaymentStatus;
import com.banking.paymentservice.event.PaymentCompletedEvent;
import com.banking.paymentservice.event.PaymentFailedEvent;
import com.banking.paymentservice.exception.InvalidPaymentSignatureException;
import com.banking.paymentservice.exception.PaymentNotFoundException;
import com.banking.paymentservice.repository.PaymentRepository;
import com.razorpay.Order;
import com.razorpay.RazorpayClient;
import com.razorpay.RazorpayException;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Service
@Slf4j
@RequiredArgsConstructor
public class PaymentService {
	private final PaymentRepository paymentRepository;
	private final KafkaTemplate<String, Object> kafkaTemplate;

	@Value("${razorpay.key-id}")
	private String razorpayKeyId;
	@Value("${razorpay.key-secret}")
	private String razorpayKeySecret;

	/*
	 * Create Razorpay payment order: - FLOW:- 1- Create order in Razorpay 2- Save
	 * Payment record in DB 3- Return order details to frontend 4- Frontend show
	 * Razorpay Checkout. 5- User pays 6- Razorpay calls webhook
	 */

	public PaymentOrderResponse createPaymentOrder(CreatePaymentRequest request) throws RazorpayException {
		log.info("Creating payment order for account: {} amount: {}", request.getAccountNumber(), request.getAmount());
		RazorpayClient razorpayClient = new RazorpayClient(razorpayKeyId, razorpayKeySecret);
		// Converted Amount - INR --> paise (1Rs ---> 100 paise) , USD ---> Cent
		int convertedAmount = request.getAmount().multiply(BigDecimal.valueOf(100)).intValue();
		JSONObject orderRequest = new JSONObject();
		orderRequest.put("amount", convertedAmount);
		orderRequest.put("currency", "INR");
		orderRequest.put("receipt",
				"rcpt_" + System.currentTimeMillis() + UUID.randomUUID().toString().replace("-", "").substring(0, 10));
		Order razorpayOrder = razorpayClient.orders.create(orderRequest);
		log.info("Razorpay order created: {}", razorpayOrder.get("id").toString());

		// Save payment record
		Payment payment = Payment.builder().accountNumber(request.getAccountNumber()).amount(request.getAmount())
				.email(request.getEmail()).currency("INR").description(request.getDescription())
				.paymentStatus(PaymentStatus.CREATED).razorpayOrderId(razorpayOrder.get("id").toString()).build();
		Payment savedPayment = paymentRepository.save(payment);
		return mapToPaymentOrderResponse(savedPayment);

	}

	public void handleWebhook(Map<String, Object> payload) {
		log.info("Received Razorpay webhook: {}", payload.get("event"));
		String event = (String) payload.get("event");
		if (KafkaTopics.PAYMENT_CAPTURED_TOPIC.equals(event)) {
			handlePaymentSuccess(payload);

		} else if (KafkaTopics.PAYMENT_FAILED_TOPIC.equals(event)) {
			handlePaymentFailure(payload);

		}

	}

	private PaymentOrderResponse mapToPaymentOrderResponse(Payment payment) {
		return PaymentOrderResponse.builder().amount(payment.getAmount()).currency(payment.getCurrency())
				.paymentId(payment.getId()).razorpayOrderId(payment.getRazorpayOrderId()).razorpayKeyId(razorpayKeyId)
				.email(payment.getEmail()).status(payment.getPaymentStatus().toString()).build();
	}

	private void handlePaymentSuccess(Map<String, Object> payload) {
		// handle success payment
		try {
			Map<String, Object> paymentData = extractPaymentData(payload);
			String orderId = (String) paymentData.get("order_id");
			String paymentId = (String) paymentData.get("id");
			Payment payment = paymentRepository.findByRazorpayOrderId(orderId)
					.orElseThrow(() -> new PaymentNotFoundException(orderId));
			payment.setPaymentStatus(PaymentStatus.COMPLETED);
			payment.setRazorpayPaymentId(paymentId);
			paymentRepository.save(payment);

			// Publish payment completed event
			PaymentCompletedEvent event = PaymentCompletedEvent.builder().accountNumber(payment.getAccountNumber()).email(payment.getEmail())
					.amount(payment.getAmount()).paymentId(payment.getId())
					.razorpayPaymentId(payment.getRazorpayPaymentId()).build();
			kafkaTemplate.send(KafkaTopics.PAYMENT_COMPLETED_TOPIC, payment.getId(), event);
			log.info("Payment completed: {}", payment.getId());

		} catch (Exception e) {
			log.error("Error handling payment success: {}", e.getMessage());
		}

	}

	private void handlePaymentFailure(Map<String, Object> payload) {
		// handle payment failure
		try {
			Map<String, Object> paymentData = extractPaymentData(payload);
			String orderId = (String) paymentData.get("order_id");
			Payment payment = paymentRepository.findByRazorpayOrderId(orderId)
					.orElseThrow(() -> new PaymentNotFoundException(orderId));
			payment.setPaymentStatus(PaymentStatus.FAILED);
			payment.setFailureReason(PaymentMessage.PAYMENT_FAILED_VIA_RAZORPAY);
			paymentRepository.save(payment);

			// Publish payment failed event
			PaymentFailedEvent failedEvent = PaymentFailedEvent.builder().accountNumber(payment.getAccountNumber()).email(payment.getEmail())
					.amount(payment.getAmount()).paymentId(payment.getId())
					.reason(PaymentMessage.PAYMENT_FAILED_VIA_RAZORPAY).build();
			kafkaTemplate.send(KafkaTopics.PAYMENT_FAILED_TOPIC, payment.getId(), failedEvent);
			log.info("Payment failed: {}", payment.getId());

		} catch (Exception e) {
			log.error("Error handling payment failed: {}", e.getMessage());
		}

	}

	private Map<String, Object> extractPaymentData(Map<String, Object> payload) {
		Map<String, Object> entity = (Map<String, Object>) payload.get("payload");
		Map<String, Object> paymentWrapper = (Map<String, Object>) entity.get("payment");
		return (Map<String, Object>) paymentWrapper.get("entity");

	}

	public void verifyPayment(Map<String, String> request) throws RazorpayException {

		String razorpayOrderId = request.get("razorpay_order_id");
		String razorpayPaymentId = request.get("razorpay_payment_id");
		String razorpaySignature = request.get("razorpay_signature");

		// Verify payment signature
		JSONObject attributes = new JSONObject();
		attributes.put("razorpay_order_id", razorpayOrderId);
		attributes.put("razorpay_payment_id", razorpayPaymentId);
		attributes.put("razorpay_signature", razorpaySignature);

		boolean isValid = Utils.verifyPaymentSignature(attributes, razorpayKeySecret);

		if (!isValid) {
			throw new InvalidPaymentSignatureException();
		}

		log.info("Payment signature verified successfully for order: {}", razorpayOrderId);
	}

}
