package com.banking.paymentservice.event;

import java.math.BigDecimal;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class PaymentCompletedEvent {
	private String paymentId;
	private String accountNumber;
	private BigDecimal amount;
	private String razorpayPaymentId;
	private String email;
	

}
