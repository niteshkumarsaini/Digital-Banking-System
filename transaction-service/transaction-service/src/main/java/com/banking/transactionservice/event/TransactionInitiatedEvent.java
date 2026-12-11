package com.banking.transactionservice.event;

import java.math.BigDecimal;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@AllArgsConstructor
@NoArgsConstructor
@Data
@Builder
public class TransactionInitiatedEvent {
  private String transactionId;
  private String senderAccountNumber;
  private String receiverAccountNumber;
  private BigDecimal amount;
  private String description;

}
