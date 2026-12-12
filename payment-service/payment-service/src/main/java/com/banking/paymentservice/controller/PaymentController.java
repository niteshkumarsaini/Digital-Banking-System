package com.banking.paymentservice.controller;

import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.banking.paymentservice.constant.PaymentMessage;
import com.banking.paymentservice.dto.CreatePaymentRequest;
import com.banking.paymentservice.dto.PaymentOrderResponse;
import com.banking.paymentservice.service.PaymentService;
import com.razorpay.RazorpayException;

import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import java.util.Map;

@RestController
@RequiredArgsConstructor
@Slf4j
@RequestMapping("/api/v1/payments")
public class PaymentController {
	private final PaymentService paymentService;

	@PostMapping("/create-order")
	public ResponseEntity<PaymentOrderResponse> createPaymentOrder(@RequestBody @Valid CreatePaymentRequest request)
			throws RazorpayException {
		return ResponseEntity.status(HttpStatus.CREATED).body(paymentService.createPaymentOrder(request));
	}

	@PostMapping("/webhook")
	public ResponseEntity<String> handleWebhook(@RequestBody Map<String, Object> payload) {
		paymentService.handleWebhook(payload);
		return ResponseEntity.ok(PaymentMessage.WEBHOOK_PROCESSED);

	}

	@PostMapping("/verify")
	public ResponseEntity<String> verifyPayment(@RequestBody Map<String, String> request) throws RazorpayException {

		paymentService.verifyPayment(request);

		return ResponseEntity.ok(PaymentMessage.PAYMENT_SIGNATURE_VERIFIED);
	}

}
