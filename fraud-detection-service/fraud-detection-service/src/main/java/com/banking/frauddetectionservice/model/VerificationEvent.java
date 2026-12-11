package com.banking.frauddetectionservice.model;

import java.math.BigDecimal;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class VerificationEvent {
  private String transactionId;
  private String accountNumber;
  private BigDecimal amount;
  private String reason;

}
