\# Data Dictionary

\## Parity Forge - Fraud Detection & Banking Analytics Datasets

Version: 1.0

Purpose:

This document provides a high-level overview of all datasets selected for the Parity Forge platform. It acts as a reference guide for data engineers, analysts, application developers, AI agents, and business users who need to understand the structure, purpose, and business value of each dataset.

\---

\# Dataset 1

\# Financial Transaction Intelligence Dataset 2026

\## Purpose

This dataset simulates a modern digital banking ecosystem. It contains customers, transactions, merchants, cards, and devices, making it suitable for fraud detection, risk monitoring, customer analytics, and transaction analysis.

This dataset can answer questions such as:

\- Who performed a transaction?

\- Which merchant received the payment?

\- Which card was used?

\- From which device was the transaction initiated?

\- Was the transaction potentially fraudulent?

\---

\## Files Included

customers.csv

merchants.csv

transactions.csv

cards.csv

devices.csv

\---

\## customers.csv

Stores customer master information.

Example:

Customer ID: C001

Name: John Smith

Age: 34

City: New York

Business Use:

\- Customer analytics

\- Customer segmentation

\- Customer profiling

\- Customer onboarding analysis

\---

\## merchants.csv

Stores merchant information.

Example:

Merchant ID: M001

Merchant Name: Amazon

Category: Ecommerce

City: Seattle

Business Use:

\- Merchant analytics

\- Spending pattern analysis

\- Merchant risk assessment

\- Category-based reporting

\---

\## transactions.csv

Stores transaction activity performed by customers.

Example:

Transaction ID: T1001

Customer ID: C001

Merchant ID: M001

Amount: 250

Fraud Flag: No

Business Use:

\- Fraud detection

\- Transaction monitoring

\- Risk assessment

\- Spending behavior analysis

\---

\## cards.csv

Stores customer card information.

Example:

Card ID: CARD001

Customer ID: C001

Card Type: Credit Card

Status: Active

Business Use:

\- Card management

\- Card activity tracking

\- Card fraud investigation

\---

\## devices.csv

Stores device information used by customers.

Example:

Device ID: D001

Customer ID: C001

Device Type: Mobile

Operating System: Android

Business Use:

\- Device fingerprinting

\- Fraud detection

\- Suspicious login detection

\---

\## Relationships

Customer

    |

    +--- Card

    |

    +--- Device

    |

    +--- Transaction

              |

              +--- Merchant

\---

\## Real World Example

Customer John Smith uses his credit card through an Android phone to purchase a product from Amazon.

The dataset allows investigators to track:

\- Customer

\- Device

\- Card

\- Merchant

\- Transaction

all in one flow.

\====================================================================

\# Dataset 2

\# Synthetic Global Bank Transactions Dataset

\## Purpose

This dataset focuses on large-scale banking transactions and customer information.

The dataset contains approximately:

\- 60,000 customers

\- 1,000,000 transactions

making it ideal for performance testing, batch processing, data engineering pipelines, dashboard development, and fraud monitoring.

\---

\## Files Included

customers.csv

transactions.csv

\---

\## customers.csv

Stores banking customer information.

Example:

Customer ID: C1001

Name: Robert Brown

Country: USA

Account Type: Savings

Business Use:

\- Customer analytics

\- Customer segmentation

\- Geographic analysis

\- Banking insights

\---

\## transactions.csv

Stores banking transactions performed by customers.

Example:

Transaction ID: TXN001

Customer ID: C1001

Amount: 720

Merchant Category: Electronics

Fraud: No

Business Use:

\- Banking transaction analytics

\- Fraud detection

\- Transaction monitoring

\- Revenue analysis

\- Spending behavior analysis

\---

\## Relationships

Customer

    |

    +--- Transaction

\---

\## Real World Example

A customer in the United States performs hundreds of transactions every year.

Using this dataset, analysts can answer:

\- Who spends the most?

\- Which country generates the highest transaction volume?

\- Which customers show suspicious activity?

\- Which transactions were marked as fraud?

\---

\## Why This Dataset Is Important

This dataset is ideal for:

\- Batch Processing

\- Event-Driven Processing

\- Data Quality Validation

\- Dashboard Testing

\- ETL Pipeline Development

\- Agent-based Monitoring

\====================================================================

\# Dataset 3

\# Financial Transaction and Fraud Detection Dataset

\## Purpose

This dataset focuses on account-to-account transactions, fraud detection, risk analysis, suspicious activity monitoring, and financial investigations.

Unlike the previous datasets, this dataset emphasizes money movement between accounts.

\---

\## Files Included

Accounts.csv

Financial\_Transactions.csv

\---

\## Accounts.csv

Stores account master information.

Example:

Account ID: A001

Account Holder: John Smith

Balance: 25000

Risk Score: 15

Business Use:

\- Account management

\- Risk scoring

\- Customer risk profiling

\- Banking analytics

\---

\## Financial\_Transactions.csv

Stores money transfers between accounts.

Example:

Transaction ID: FT001

Sender Account: A001

Receiver Account: A002

Amount: 1500

Fraud Flag: No

Business Use:

\- Transfer monitoring

\- Fraud detection

\- AML investigations

\- Risk analytics

\- Suspicious transaction identification

\---

\## Relationships

Account A

      |

      | Transfer

      v

Account B

\---

\## Real World Example

Account A001 transfers ₹12,000 to Account A002.

The system records:

\- Sender Account

\- Receiver Account

\- Transfer Amount

\- Timestamp

\- Fraud Status

\- Risk Information

This allows investigators to identify unusual money movements and potentially fraudulent transactions.

\====================================================================

\# Combined Dataset Architecture

When all three datasets are loaded into Parity Forge, they collectively provide:

Customers

Accounts

Cards

Devices

Merchants

Transactions

Fraud Indicators

Risk Scores

Account Transfers

\---

\## Unified Business View

Customer

    |

    +--- Account

    |

    +--- Card

    |

    +--- Device

    |

    +--- Transaction

               |

               +--- Merchant

               |

               +--- Fraud Flag

\---

\## Primary Entities

Customer

Account

Merchant

Card

Device

Transaction

Fraud Event

Risk Score

\---

\## Key Identifiers

customer\_id

account\_id

merchant\_id

transaction\_id

card\_id

device\_id

\---

\# Major Use Cases Supported

\## Fraud Detection

\- Payment fraud detection

\- Transaction fraud detection

\- Customer fraud analysis

\- Merchant fraud monitoring

\- Suspicious transfer detection

\---

\## Banking Analytics

\- Customer behavior analytics

\- Account analytics

\- Merchant analytics

\- Spending trends

\- Financial reporting

\---

\## Data Engineering

\- Multi-dataset ingestion

\- Batch processing

\- Event-driven processing

\- Data quality checks

\- Data reconciliation

\- ETL pipeline testing

\---

\## AI and Machine Learning

\- Fraud prediction

\- Risk scoring

\- Customer segmentation

\- Anomaly detection

\- Behavioral analytics

\---

\# Golden Rule

Before building dashboards, AI models, or agent workflows:

1\. Standardize all IDs.

2\. Create primary key relationships.

3\. Validate data quality.

4\. Remove duplicates.

5\. Build a unified schema.

This ensures all datasets can work together seamlessly within the Parity Forge platform.