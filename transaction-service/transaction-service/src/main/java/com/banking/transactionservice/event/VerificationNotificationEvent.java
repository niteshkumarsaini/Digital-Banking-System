package com.banking.transactionservice.event;

import java.math.BigDecimal;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class VerificationNotificationEvent {
  private String transactionId;
  private String accountNumber;
  private String reason;
  private String otp;
  private BigDecimal amount;
}
