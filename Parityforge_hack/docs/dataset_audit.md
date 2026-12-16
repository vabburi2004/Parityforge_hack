# Dataset Audit & Compliance Report

**Audit Date:** 2026-12-13  
**Workspace:** `Parityforge_hack/datasets`  
**Compliance Verdict:** **PASS — All datasets are synthetic/non-production. Safe for local processing and schema-only LLM prompts.**

> [!NOTE]
> Per project security rules, raw dataset rows were never sent to any external model. Only schema metadata and aggregate summary statistics computed locally were inspected and documented here.

---

## 1. Executive Summary & Compliance Check

Eight CSV data files across three dataset directories (`dataset-1`, `dataset-2`, `dataset-3`) plus one reference file (`data_dictionary.md`) were found under `datasets/`.

### PII & Confidentiality Screening
| Check Category | Finding | Status |
|---|---|---|
| **Personal Names** | No `name` or `account_holder` columns exist in any CSV (despite illustrative examples in `data_dictionary.md`). | PASS (Synthetic) |
| **Contact / Address PII** | No email addresses, phone numbers, SSNs, or street addresses exist in any file. Geographic columns in `dataset-1` are limited to 5 countries, 5 states, and 7 macro cities (`Bengaluru`, `Chennai`, `Delhi`, `Hyderabad`, `Mumbai`, `New York`, `San Francisco`), plus random uniform coordinates (`geo_latitude` ∈ [-89.98, 89.96], `geo_longitude` ∈ [-179.94, 179.98]). | PASS (Synthetic) |
| **Company / Merchant Names** | `dataset-1/merchants.csv` has `merchant_name` values formatted strictly as `Merchant_1` through `Merchant_200`. No real company names exist. | PASS (Synthetic) |
| **Identifier Columns (`*_id`)** | All ID columns use sequential synthetic prefixes (`C000001`–`C001000`, `CARD000001`–`CARD001200`, `D000001`–`D001500`, `M00001`–`M00200`, `T00000001`–`T00010000`, `TXN000000`–`TXN011999`, `ACC00000`–`ACC01799`) or dense integer sequences (`0`–`999999`, `1`–`60000`). Flagged as **synthetic surrogate identifiers**, not real account/card numbers or SSNs. | PASS (Synthetic) |
| **Demographics (`age`, `gender`, `occupation`)** | Present only in `dataset-1/customers.csv` with synthetic uniform distributions (`age` 18–70, 3 genders, 7 generic occupations). Cannot re-identify any real individual. | PASS (Synthetic) |

### Documentation Discrepancy Note
- `datasets/data_dictionary.md` references `Accounts.csv` under Dataset 3 and illustrative `Name` fields in Datasets 1–3; neither `Accounts.csv` nor any `Name` column is present in the actual CSV files.
- `dataset-2/customers.csv` contains `customer_id` in `[1, 60000]`, whereas `dataset-2/transactions.csv` contains `customer_id` in `[0, 59999]`, leaving `customer_id = 0` unmatched in `customers.csv` (a useful real-world NULL-join edge case for Pipeline C).

---

## 2. Dataset-to-Pipeline Mapping (Financial Services Domain)

| Dataset | Industry / Domain | Mapped Pipeline | Rationale |
|---|---|---|---|
| **dataset-1** (`transactions.csv`, `customers.csv`, `merchants.csv`, `cards.csv`, `devices.csv`) | FS — Card Payments & Digital Fraud Operations | **Pipeline A** (`pipeline_a_fraud_enrichment`) | Rich relational star schema (`customer_id`, `merchant_id`, `device_id` / `card_id`) ideal for multi-table joins, transaction filtering, NULL handling (`loan_status` 33.60% NULL), and derived risk/velocity features. |
| **dataset-3** (`Financial_Transactions.csv`) | FS — AML & Account-to-Account Risk Monitoring | **Pipeline B** (`pipeline_b_account_risk_scd2`) | Time-ordered account transfer ledger (`Sender_Account_ID` `ACC00000`–`ACC01799` across Q1 2025) with changing `Sender_Account_Risk_Score` and `Balance_After`, ideal for Slowly Changing Dimension Type 2 (`effective_from`, `effective_to`, `is_current`). |
| **dataset-2** (`transactions.csv`, `customers.csv`) | FS — Retail Banking & Merchant Fee/Fraud Settlement | **Pipeline C** (`pipeline_c_merchant_tier_agg`) | High-volume ledger (1,000,000 transactions × 60,000 customers) with `customer_id = 0` unmatched NULL-join behavior, `merchant_category` tiered rebates/fees, rounding rules, and classic T-SQL integer-division trap (`SUM(is_fraud) / COUNT(*)`). |

---

## 3. File-by-File Inventory & Column Profiles

### 3.1 `dataset-1/cards.csv`
- **Format:** CSV (UTF-8, comma-delimited, 0.06 MB)
- **Row Count:** 1,200 | **Columns:** 8 | **Exact Duplicate Rows:** 0 (0.00%)
- **Key Candidates:** `card_id` (unique, 0 nulls)

| Column | Type | Nulls (%) | Unique Values | Key Candidate | Value Range / Distribution |
|---|---|---:|---:|:---:|---|
| `card_id` | string | 0 (0.00%) | 1,200 | Yes | `CARD000001` .. `CARD001200` |
| `customer_id` | string | 0 (0.00%) | 699 | No | `C000003` .. `C001000` (max 5 cards/customer) |
| `card_type` | string | 0 (0.00%) | 2 | No | `Debit` (610), `Credit` (590) |
| `network` | string | 0 (0.00%) | 3 | No | `Visa` (437), `Mastercard` (402), `RuPay` (361) |
| `card_limit` | int64 | 0 (0.00%) | 1,199 | No | `50594` .. `999811` |
| `utilization_rate` | float64 | 0 (0.00%) | 101 | No | `0.0` .. `1.0` |
| `reward_program` | string | 0 (0.00%) | 2 | No | `Yes` (623), `No` (577) |
| `card_age` | int64 | 0 (0.00%) | 10 | No | `1` .. `10` |

### 3.2 `dataset-1/customers.csv`
- **Format:** CSV (UTF-8, comma-delimited, 0.10 MB)
- **Row Count:** 1,000 | **Columns:** 15 | **Exact Duplicate Rows:** 0 (0.00%)
- **Key Candidates:** `customer_id` (unique, 0 nulls); (`annual_income` happens to have 1,000 distinct values in this sample, not a semantic key)

| Column | Type | Nulls (%) | Unique Values | Key Candidate | Value Range / Distribution |
|---|---|---:|---:|:---:|---|
| `customer_id` | string | 0 (0.00%) | 1,000 | Yes | `C000001` .. `C001000` |
| `age` | int64 | 0 (0.00%) | 53 | No | `18` .. `70` |
| `gender` | string | 0 (0.00%) | 3 | No | `Other` (355), `Male` (333), `Female` (312) |
| `country` | string | 0 (0.00%) | 5 | No | `Canada` .. `USA` (`Germany`: 209, `Canada`: 204, `USA`: 204) |
| `state` | string | 0 (0.00%) | 5 | No | `California` .. `Texas` (`Texas`: 217, `California`: 209, `Tamil Nadu`: 200) |
| `city` | string | 0 (0.00%) | 7 | No | `Bengaluru` .. `San Francisco` (`Delhi`: 162, `Chennai`: 149, `Hyderabad`: 146) |
| `occupation` | string | 0 (0.00%) | 7 | No | `Analyst` .. `Teacher` (`Manager`: 161, `Student`: 151, `Doctor`: 145) |
| `annual_income` | int64 | 0 (0.00%) | 1,000 | No (semantic) | `302866` .. `2994163` |
| `credit_score` | int64 | 0 (0.00%) | 476 | No | `300` .. `900` |
| `customer_since` | string (date) | 0 (0.00%) | 893 | No | `2015-01-03` .. `2025-12-13` |
| `account_type` | string | 0 (0.00%) | 3 | No | `Premium` (347), `Current` (343), `Savings` (310) |
| `risk_level` | string | 0 (0.00%) | 3 | No | `Low` (698), `Medium` (194), `High` (108) |
| `total_accounts` | int64 | 0 (0.00%) | 5 | No | `1` .. `5` |
| `avg_monthly_balance` | int64 | 0 (0.00%) | 999 | No | `5569` .. `499999` |
| `loan_status` | string | **336 (33.60%)** | 2 | No | `Closed` (337), `Active` (327), `NULL` (336) |

### 3.3 `dataset-1/devices.csv`
- **Format:** CSV (UTF-8, comma-delimited, 0.07 MB)
- **Row Count:** 1,500 | **Columns:** 8 | **Exact Duplicate Rows:** 0 (0.00%)
- **Key Candidates:** `device_id` (unique, 0 nulls)

| Column | Type | Nulls (%) | Unique Values | Key Candidate | Value Range / Distribution |
|---|---|---:|---:|:---:|---|
| `device_id` | string | 0 (0.00%) | 1,500 | Yes | `D000001` .. `D001500` |
| `customer_id` | string | 0 (0.00%) | 773 | No | `C000001` .. `C001000` (up to 7 devices/customer) |
| `device_type` | string | 0 (0.00%) | 3 | No | `Desktop` (511), `Mobile` (496), `POS` (493) |
| `manufacturer` | string | 0 (0.00%) | 3 | No | `Apple` (772), `Samsung` (378), `Dell` (350) |
| `operating_system` | string | 0 (0.00%) | 4 | No | `Android` .. `macOS` (`iOS`: 393, `macOS`: 379, `Android`: 378) |
| `rooted` | string | 0 (0.00%) | 2 | No | `No` (760), `Yes` (740) |
| `biometric_enabled` | string | 0 (0.00%) | 2 | No | `Yes` (758), `No` (742) |
| `trusted_device` | string | 0 (0.00%) | 2 | No | `Yes` (771), `No` (729) |

### 3.4 `dataset-1/merchants.csv`
- **Format:** CSV (UTF-8, comma-delimited, 0.01 MB)
- **Row Count:** 200 | **Columns:** 10 | **Exact Duplicate Rows:** 0 (0.00%)
- **Key Candidates:** `merchant_id`, `merchant_name`

| Column | Type | Nulls (%) | Unique Values | Key Candidate | Value Range / Distribution |
|---|---|---:|---:|:---:|---|
| `merchant_id` | string | 0 (0.00%) | 200 | Yes | `M00001` .. `M00200` |
| `merchant_name` | string | 0 (0.00%) | 200 | Yes | `Merchant_1` .. `Merchant_200` |
| `category` | string | 0 (0.00%) | 7 | No | `Electronics` .. `Travel` |
| `city` | string | 0 (0.00%) | 7 | No | `Bengaluru` .. `San Francisco` |
| `country` | string | 0 (0.00%) | 5 | No | `Canada` .. `USA` |
| `years_in_business` | int64 | 0 (0.00%) | 30 | No | `1` .. `30` |
| `monthly_revenue` | int64 | 0 (0.00%) | 200 | No (semantic) | `126701` .. `9975362` |
| `risk_score` | float64 | 0 (0.00%) | 88 | No | `0.01` .. `0.99` |
| `fraud_history` | string | 0 (0.00%) | 2 | No | `No` (102), `Yes` (98) |
| `online_store` | string | 0 (0.00%) | 2 | No | `No` (110), `Yes` (90) |

### 3.5 `dataset-1/transactions.csv`
- **Format:** CSV (UTF-8, comma-delimited, 1.87 MB)
- **Row Count:** 10,000 | **Columns:** 29 | **Exact Duplicate Rows:** 0 (0.00%)
- **Key Candidates:** `transaction_id`

| Column | Type | Nulls (%) | Unique Values | Key Candidate | Value Range / Distribution |
|---|---|---:|---:|:---:|---|
| `transaction_id` | string | 0 (0.00%) | 10,000 | Yes | `T00000001` .. `T00010000` |
| `customer_id` | string | 0 (0.00%) | 1,000 | No | `C000001` .. `C001000` |
| `merchant_id` | string | 0 (0.00%) | 200 | No | `M00001` .. `M00200` |
| `timestamp` | string (ts) | 0 (0.00%) | 9,935 | No | `2025-01-01 01:01:00` .. `2026-05-01 22:54:00` |
| `amount` | float64 | 0 (0.00%) | 9,994 | No | `24.65` .. `99996.03` |
| `currency` | string | 0 (0.00%) | 1 | No | `INR` (10,000) |
| `payment_method` | string | 0 (0.00%) | 4 | No | `Credit Card` (2,580), `UPI` (2,506), `Wallet` (2,462), etc. |
| `transaction_type` | string | 0 (0.00%) | 3 | No | `Purchase` (3,386), `Refund` (3,331), `Transfer` (3,283) |
| `merchant_category` | string | 0 (0.00%) | 7 | No | `Electronics` .. `Travel` |
| `device_type` | string | 0 (0.00%) | 3 | No | `Desktop` (3,367), `Mobile` (3,334), `POS` (3,299) |
| `operating_system` | string | 0 (0.00%) | 4 | No | `Android` .. `macOS` |
| `browser` | string | 0 (0.00%) | 4 | No | `Chrome` .. `Safari` |
| `IP_country` | string | 0 (0.00%) | 5 | No | `Canada` .. `USA` |
| `geo_latitude` | float64 | 0 (0.00%) | 10,000 | No (semantic) | `-89.982161` .. `89.9585` |
| `geo_longitude` | float64 | 0 (0.00%) | 10,000 | No (semantic) | `-179.939787` .. `179.97821` |
| `distance_from_home` | float64 | 0 (0.00%) | 9,069 | No | `0.02` .. `500.0` |
| `login_duration` | int64 | 0 (0.00%) | 596 | No | `5` .. `600` |
| `transaction_hour` | int64 | 0 (0.00%) | 24 | No | `0` .. `23` |
| `day_of_week` | string | 0 (0.00%) | 7 | No | `Monday` .. `Sunday` |
| `weekend` | string | 0 (0.00%) | 2 | No | `No` (7,128), `Yes` (2,872) |
| `international` | string | 0 (0.00%) | 2 | No | `Yes` (5,021), `No` (4,979) |
| `failed_login_attempts` | int64 | 0 (0.00%) | 6 | No | `0` .. `5` |
| `previous_transactions_24h` | int64 | 0 (0.00%) | 31 | No | `0` .. `30` |
| `average_spending_30d` | float64 | 0 (0.00%) | 9,992 | No | `503.46` .. `49998.33` |
| `spending_change` | float64 | 0 (0.00%) | 8,165 | No | `-79.98` .. `150.0` |
| `merchant_risk` | float64 | 0 (0.00%) | 101 | No | `0.0` .. `1.0` |
| `customer_risk` | string | 0 (0.00%) | 3 | No | `Low` (3,339), `Medium` (3,344), `High` (3,317) |
| `fraud_probability` | float64 | 0 (0.00%) | 82 | No | `0.0` .. `1.0` |
| `is_fraud` | int64 | 0 (0.00%) | 2 | No | `0` .. `1` |

### 3.6 `dataset-2/customers.csv`
- **Format:** CSV (UTF-8, comma-delimited, 0.33 MB)
- **Row Count:** 60,000 | **Columns:** 1 | **Exact Duplicate Rows:** 0 (0.00%)
- **Key Candidates:** `customer_id`

| Column | Type | Nulls (%) | Unique Values | Key Candidate | Value Range / Distribution |
|---|---|---:|---:|:---:|---|
| `customer_id` | int64 | 0 (0.00%) | 60,000 | Yes | `1` .. `60000` |

### 3.7 `dataset-2/transactions.csv`
- **Format:** CSV (UTF-8, comma-delimited, 75.26 MB)
- **Row Count:** 1,000,000 | **Columns:** 8 | **Exact Duplicate Rows:** 0 (0.00%)
- **Key Candidates:** `transaction_id`

| Column | Type | Nulls (%) | Unique Values | Key Candidate | Value Range / Distribution |
|---|---|---:|---:|:---:|---|
| `transaction_id` | int64 | 0 (0.00%) | 1,000,000 | Yes | `0` .. `999999` |
| `customer_id` | int64 | 0 (0.00%) | 60,000 | No | `0` .. `59999` (`customer_id=0` missing from `dataset-2/customers.csv`) |
| `transaction_timestamp` | string (ts) | 0 (0.00%) | 365 | No | `2023-01-01T00:00:00.000+02:00` .. `2023-12-31T00:00:00.000+02:00` |
| `amount` | float64 | 0 (0.00%) | 1,000,000 | No (semantic) | `0.000420` .. `999.998865` |
| `merchant_category` | string | 0 (0.00%) | 5 | No | `electronics`, `fashion`, `gaming`, etc. |
| `is_fraud` | int64 | 0 (0.00%) | 2 | No | `0` .. `1` |
| `year` | int64 | 0 (0.00%) | 1 | No | `2023` .. `2023` |
| `month` | int64 | 0 (0.00%) | 12 | No | `1` .. `12` |

### 3.8 `dataset-3/Financial_Transactions.csv`
- **Format:** CSV (UTF-8, comma-delimited, 1.63 MB)
- **Row Count:** 12,000 | **Columns:** 27 | **Exact Duplicate Rows:** 0 (0.00%)
- **Key Candidates:** `Transaction_ID`

| Column | Type | Nulls (%) | Unique Values | Key Candidate | Value Range / Distribution |
|---|---|---:|---:|:---:|---|
| `Transaction_ID` | string | 0 (0.00%) | 12,000 | Yes | `TXN000000` .. `TXN011999` |
| `Sender_Account_ID` | string | 0 (0.00%) | 1,796 | No | `ACC00000` .. `ACC01799` |
| `Receiver_Account_ID` | string | 0 (0.00%) | 1,795 | No | `ACC00000` .. `ACC01799` |
| `Transaction_Timestamp` | string (ts) | 0 (0.00%) | 11,995 | No | `2025-01-01 00:02:23` .. `2025-03-31 23:58:38` |
| `Transaction_Amount` | float64 | 0 (0.00%) | 11,194 | No | `5.0` .. `27009.17` |
| `Currency` | string | 0 (0.00%) | 4 | No | `INR` (9,783), `USD` (971), `EUR` (759), etc. |
| `Payment_Channel` | string | 0 (0.00%) | 5 | No | `Mobile` (4,080), `Web` (3,032), `POS` (2,184), `ATM`, etc. |
| `Transaction_Hour` | int64 | 0 (0.00%) | 24 | No | `0` .. `23` |
| `Weekend_Flag` | int64 | 0 (0.00%) | 2 | No | `0` .. `1` |
| `Sender_Account_Age_Days` | int64 | 0 (0.00%) | 1,195 | No | `20` .. `4719` |
| `Receiver_Account_Age_Days` | int64 | 0 (0.00%) | 1,195 | No | `20` .. `4719` |
| `Sender_Account_Risk_Score` | float64 | 0 (0.00%) | 1,448 | No | `0.4` .. `76.13` |
| `Receiver_Account_Risk_Score` | float64 | 0 (0.00%) | 1,447 | No | `0.4` .. `76.13` |
| `Sender_Transactions_Last_24h` | int64 | 0 (0.00%) | 16 | No | `0` .. `15` |
| `Receiver_Transactions_Last_24h` | int64 | 0 (0.00%) | 14 | No | `0` .. `13` |
| `Distinct_Devices_Last_30d` | int64 | 0 (0.00%) | 11 | No | `1` .. `11` |
| `IP_Risk_Score` | float64 | 0 (0.00%) | 4,394 | No | `0.01` .. `90.58` |
| `Geo_Distance_KM` | float64 | 0 (0.00%) | 10,656 | No | `0.16` .. `5569.07` |
| `New_Payee_Flag` | int64 | 0 (0.00%) | 2 | No | `0` .. `1` |
| `Cross_Region_Flag` | int64 | 0 (0.00%) | 2 | No | `0` .. `1` |
| `Rapid_Transfer_Flag` | int64 | 0 (0.00%) | 2 | No | `0` .. `1` |
| `Round_Amount_Flag` | int64 | 0 (0.00%) | 2 | No | `0` .. `1` |
| `Amount_Deviation_Ratio` | float64 | 0 (0.00%) | 4,089 | No | `0.065` .. `25.0` |
| `Prior_Transactions_Between_Accounts` | int64 | 0 (0.00%) | 16 | No | `0` .. `15` |
| `Balance_Before` | float64 | 0 (0.00%) | 11,971 | No | `106.78` .. `710246.27` |
| `Balance_After` | float64 | 0 (0.00%) | 11,702 | No | `0.0` .. `710165.83` |
| `Fraud_Label` | int64 | 0 (0.00%) | 2 | No | `0` .. `1` |
