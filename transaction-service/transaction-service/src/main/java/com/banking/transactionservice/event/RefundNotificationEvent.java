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
public class RefundNotificationEvent {
  private String transactionId;
  private String senderAccountNumber;
  private BigDecimal amount;
  private String reason;

}
