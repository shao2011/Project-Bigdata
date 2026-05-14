For 1 transaction, prepare these features.
(type-related features)
- "is_debit": 1 if "type" is "DEBIT", otherwise 0
- "is_cashin": 1 if "type" is "CASH_IN", otherwise 0
- "is_cashout": 1 if "type" is "CASH_OUT", otherwise 0
- "is_transfer": 1 if "type" is "TRANSFER", otherwise 0
- "is_payment": 1 if "type" is "PAYMENT", otherwise 0
(step-related features)
- "hour": ("step" - 1) % 24
- "day": floor(("step" - 1) / 24) + 1
- "is_night": 1 if "hour" >= 22 OR "hour" < 6 else 0
(sender-receiver-related)
- "orig_is_customer": 1 if "nameOrig" starts with "C" else 0
- "dest_is_customer": 1 if "nameDest" starts with "C" else 0
- "dest_is_merchant": 1 if "nameDest" starts with "M" else 0
- "txn_direction":
    + "CC" if both "nameOrig" and "nameDest" start with "C".
    + "CM" if "nameOrig" starts with "C" and "nameDest" starts with "M".
    + "MC" if "nameOrig" starts with "M" and "nameDest" starts with "C".
    + "MM" if both "nameOrig" and "nameDest" start with "M".


(sender history features)
- "orig_txn_count_1h", "orig_txn_count_6h", "orig_txn_count_24h": the total number of transactions that (1) have the same "nameOrig" as the current transaction and (2) have "step" in ["current_step" - N, "current_step" - 1], where current_step is "step" of the current transaction and N is 1 or 6 or 24.
- "orig_amount_sum_1h", "orig_amount_sum_6h", "orig_amount_sum_24h": the total amount of transactions that (1) have the same "nameOrig" as the current transaction and (2) have "step" in ["current_step" - N, "current_step" - 1], where current_step is "step" of the current transaction and N is 1 or 6 or 24.
- "orig_unique_dests_1h", "orig_unique_dests_6h", "orig_unique_dests_24h": the total number of unique receivers in transactions that (1) have the same "nameOrig" as the current transaction and (1) have "step" in ["current_step" - N, "current_step" - 1], where current_step is "step" of the current transaction and N is 1 or 6 or 24.
- "orig_transfer_count_1h", "orig_transfer_count_6h", "orig_transfer_count_24h": the total number of TRANSFER transactions that (1) have the same "nameOrig" as the current transaction and (2) have "step" in ["current_step" - N, "current_step" - 1], where current_step is "step" of the current transaction and N is 1 or 6 or 24.
- "orig_cashout_count_1h", "orig_cashout_count_6h", "orig_cashout_count_24h": the total number of CASH_OUT transactions that (1) have the same "nameOrig" as the current transaction and (2) have "step" in ["current_step" - N, "current_step" - 1], where current_step is "step" of the current transaction and N is 1 or 6 or 24.

(receiver history features)
- "dest_received_count_1h", "dest_received_count_6h", "dest_received_count_24h": the total number of transactions that (1) have the same "nameDest" as the current transaction and (2) have "step" in ["current_step" - N, "current_step" - 1], where current_step is "step" of the current transaction and N is 1 or 6 or 24.
- "dest_received_amount_sum_1h", "dest_received_amount_sum_6h", "dest_received_amount_sum_24h": the total amount of transactions that (1) have the same "nameDest" as the current transaction and (2) have "step" in ["current_step" - N, "current_step" - 1], where current_step is "step" of the current transaction and N is 1 or 6 or 24.
- "dest_unique_origins_1h", "dest_unique_origins_6h", "dest_unique_origins_24h": the total number of unique senders in transactions that (1) have the same "nameDest" as the current transaction and (2) have "step" in ["current_step" - N, "current_step" - 1], where current_step is "step" of the current transaction and N is 1 or 6 or 24.
