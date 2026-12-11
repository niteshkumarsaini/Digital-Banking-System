package com.banking.transactionservice.event;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class FraudDetectedEvent {
  private String transactionId;
  private String accountNumber;
  private String reason;
}
