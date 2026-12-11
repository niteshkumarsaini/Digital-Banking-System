package com.banking.transactionservice.dto;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import org.hibernate.annotations.CreationTimestamp;

import com.banking.transactionservice.enums.TransactionStatus;
import com.banking.transactionservice.enums.TransactionType;

import jakarta.persistence.Column;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
@Builder
public class TransactionResponse {
  private String id;
  private String senderAccountNumber;
  private String receiverAccountNumber;
  private BigDecimal amount;
  private TransactionType transactionType;
  private TransactionStatus status;
  private String description;
  private String failureReason;
  private String referenceNumber;
  private LocalDateTime createdAt;
  private LocalDateTime completedAt;
  

}
