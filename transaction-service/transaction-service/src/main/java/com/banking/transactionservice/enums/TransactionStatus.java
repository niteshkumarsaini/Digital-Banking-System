package com.banking.transactionservice.enums;


/*
 * Transaction Lifecycle Flow:
 * 
 * PENDING -> PROCESSING -> COMPLETED (clean transaction)
 *                       -> PENDING VERIFICATION (suspicious transaction)
 *                                  -> COMPLETED (VERIFIED)
 *                                  -> FLAGGED (SAGA REFUND)
 *                       -> FAILED
 *                       -> FLAGGED
 *                       
 * */
public enum TransactionStatus {
  PENDING,
  PROCESSING,
  COMPLETED,
  PENDING_VERIFICATION,
  FAILED,
  FLAGGED
}
