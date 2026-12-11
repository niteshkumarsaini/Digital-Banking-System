package com.banking.accountservice.dto;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import org.hibernate.annotations.CreationTimestamp;
import org.hibernate.annotations.UpdateTimestamp;

import com.banking.accountservice.enums.AccountStatus;
import com.banking.accountservice.enums.AccountType;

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
public class AccountResponse {
  private String id;
  private String accountNumber;
  private String accountHolderName;
  private String email;
  private String phone;
  private AccountType accountType;
  private AccountStatus status;
  private BigDecimal balance;
  private BigDecimal dailyTransactionLimit;
  private LocalDateTime createdAt;

}
