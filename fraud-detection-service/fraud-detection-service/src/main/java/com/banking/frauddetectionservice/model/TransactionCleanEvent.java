package com.banking.frauddetectionservice.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class TransactionCleanEvent {
  private String transactionId;
  private boolean fraud;
  private String reason;
}
