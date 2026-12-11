package com.banking.frauddetectionservice.enums;

import lombok.Getter;


@Getter
public enum Message {
  TO_MANY_TRANSACTION("Too many transactions in 60 seconds " + " - Velocity limit exceeded", true),
  UNUSUAL_TRANSACTION_AMOUNT("Unusual transaction amount "+ " - exceeds 3x your average", true),
  TRANSACTION_AMOUNT_EXCEED("Transaction exceed 90% of account balance", true);
  
  

  private final String meesage;
  private final boolean fraud;

  Message(String message, boolean fraud) {
    this.meesage = message;
    this.fraud=fraud;
    

  }

}
