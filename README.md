<div align="center">

# 🏦 Digital Banking System

### A Microservices-Based Banking Platform | Java • Spring Boot • Kafka • Redis

<p>
  <img src="https://img.shields.io/badge/Java-Backend-orange?logo=openjdk&logoColor=white" alt="Java">
  <img src="https://img.shields.io/badge/Spring_Boot-Microservices-6DB33F?logo=springboot&logoColor=white" alt="Spring Boot">
  <img src="https://img.shields.io/badge/Apache_Kafka-Event_Streaming-231F20?logo=apachekafka&logoColor=white" alt="Apache Kafka">
  <img src="https://img.shields.io/badge/Redis-Caching-DC382D?logo=redis&logoColor=white" alt="Redis">
  <img src="https://img.shields.io/badge/MySQL-Database-4479A1?logo=mysql&logoColor=white" alt="MySQL">
  <img src="https://img.shields.io/badge/Razorpay-Payment_Gateway-0C2451?logo=razorpay&logoColor=white" alt="Razorpay">
</p>

**A backend-focused digital banking system demonstrating distributed services, event-driven processing, fraud validation, and external payment integration.**

</div>

---

## Table of Contents

-   [Overview](#overview)
-   [Architecture](#architecture)
-   [Microservices](#microservices)
-   [Key Features](#key-features)
-   [Internal Fund Transfer Workflow](#internal-fund-transfer-workflow)
-   [External Payment Workflow](#external-payment-workflow)
-   [Saga Pattern](#saga-pattern)
-   [Technology Stack](#technology-stack)
-   [Prerequisites](#prerequisites)
-   [Getting Started](#getting-started)
-   [Configuration](#configuration)
-   [API Endpoints](#api-endpoints)
-   [Event-Driven Communication](#event-driven-communication)
-   [Exception Handling and API Errors](#-exception-handling-and-api-errors)
-   [Email Notifications](#-email-notifications)
-   [Exception Handling and API Errors](#-exception-handling-and-api-errors)
-   [Email Notifications](#-email-notifications)
-   [Caching and OTP Storage with Redis](#-caching-and-otp-storage-with-redis)
-   [Project Structure](#project-structure)
-   [Future Enhancements](#future-enhancements)

------------------------------------------------------------------------

## ✨ Project Highlights

| Capability | Implementation |
|---|---|
| Service architecture | Independent Spring Boot microservices |
| Internal transfers | Transaction orchestration with the Saga Pattern |
| Fraud validation | Asynchronous Kafka event flow |
| External payments | Razorpay integration through Payment Service |
| Performance and OTP lifecycle | Redis caching and short-lived OTP storage |
| Exception handling | Centralized API error responses for account errors |
| Expired verification | Scheduled refund for transfers left pending beyond the OTP deadline |
| Email notifications | HTML-formatted transaction notification messages |
| Persistence | MySQL relational database |
| API entry point | Spring Cloud Gateway |

---

## 📌 Overview

This repository is intended as a practical backend engineering showcase. It separates banking capabilities into independently deployable services and uses the communication style best suited to each workflow: REST for request/response operations and Kafka for asynchronous event processing.



The Digital Banking System is designed as a collection of independent
services, each responsible for a specific banking capability. Services
communicate through REST APIs when synchronous communication is required
and Apache Kafka when asynchronous, event-driven communication is
appropriate.

The application supports two main payment scenarios:

-   **Internal fund transfers:** Money is transferred between accounts
    managed by the banking system. The Transaction Service coordinates
    the workflow, while the Fraud Detection Service validates
    transactions asynchronously.
-   **External payments:** The Payment Service integrates with Razorpay
    to create and process payments through an external payment gateway.

Redis is used for caching and fast data retrieval, MySQL is used for
persistent storage, and the Saga Pattern coordinates distributed
operations that span multiple services.

## 🏗️ Architecture

The application follows a microservices architecture with the following
components:

  -----------------------------------------------------------------------
  Component                           Responsibility
  ----------------------------------- -----------------------------------
  API Gateway                         Entry point for client requests and
                                      routing to backend services

  Account Service                     Account creation, account details,
                                      balance retrieval, debit and credit
                                      operations

  Transaction Service                 Internal transfers, transaction
                                      lifecycle, transaction history and
                                      OTP verification

  Fraud Detection Service             Asynchronous transaction validation
                                      and fraud checks

  Payment Service                     External payment processing through
                                      Razorpay

  Notification Service                Sending notifications for relevant
                                      banking events

  Apache Kafka                        Asynchronous event communication
                                      between services

  Redis                               Caching and fast data retrieval

  MySQL                               Persistent relational data storage
  -----------------------------------------------------------------------

### High-Level Communication

``` text
                         Client
                           |
                           v
                     API Gateway
                           |
          +----------------+----------------+
          |                |                |
          v                v                v
    Account Service  Transaction Service  Payment Service
          ^                |                |
          |                |                v
          |                |             Razorpay
          |                |
          |           Apache Kafka
          |                |
          |                v
          |       Fraud Detection Service
          |                |
          |          Apache Kafka
          |                |
          +----------------+
                           |
                           v
                  Notification Service

             Redis: Caching / Fast Retrieval
             MySQL: Persistent Data Storage
```

*This is a conceptual overview of the service interactions. Refer to the
individual service configurations for the exact runtime topology and
communication setup.*

## 🧩 Microservices

### 1. Account Service

Responsible for managing customer bank accounts and account-related
operations.

**Responsibilities:** - Create bank accounts. - Retrieve account details
using an account number. - Retrieve the current account balance. - Block
accounts. - Deduct balances during internal transfers. - Credit balances
when a transfer is completed or a compensating action is required.

**Example API operations:** - `POST /api/v1/accounts` -
`GET /api/v1/accounts/{accountNumber}` -
`GET /api/v1/accounts/{accountNumber}/balance` -
`PUT /api/v1/accounts/{accountNumber}/block` -
`PUT /api/v1/accounts/{accountNumber}/deduct` -
`PUT /api/v1/accounts/{accountNumber}/credit`

### 2. Transaction Service

Responsible for coordinating internal fund transfers and managing
transaction information.

**Responsibilities:** - Initiate fund transfers between accounts. -
Maintain transaction details and status. - Retrieve transaction
information by transaction ID. - Retrieve transaction history for an
account. - Verify transactions using OTP. - Coordinate the internal
transfer workflow with the Account Service and Fraud Detection
Service. - Handle successful, rejected, and compensating transaction
paths. - Automatically refund transfers that remain pending after the OTP verification deadline.

**Example API operations:** - `POST /api/v1/transactions/transfer` -
`GET /api/v1/transactions/{transactionId}` -
`GET /api/v1/transactions/account/{accountNumber}` -
`POST /api/v1/transactions/{transactionId}/verify?otp={otp}`

### 3. Fraud Detection Service

Responsible for validating transactions and identifying potentially
suspicious activity.

**Responsibilities:** - Consume transaction events published by the
Transaction Service. - Evaluate transactions using configured fraud
detection rules. - Publish fraud validation results through Apache
Kafka. - Allow the Transaction Service to continue or stop the transfer
workflow based on the validation result.

The service uses asynchronous event communication so that fraud
validation does not require the Transaction Service to make a
synchronous request and wait for the fraud check to finish.

### 4. Payment Service

Responsible for processing external payments through the Razorpay
payment gateway.

**Responsibilities:** - Create external payment orders using Razorpay. -
Handle payment verification. - Process payment status updates. - Handle
payment gateway callbacks and webhook notifications. - Keep external
payment processing responsibilities separate from internal
account-to-account transfers.

### 5. API Gateway

Acts as the single entry point for client requests.

**Responsibilities:** - Route incoming requests to the appropriate
microservice. - Provide a centralized access point for backend APIs. -
Keep clients from needing to call each internal service directly.

### 6. Notification Service

Responsible for sending notifications related to banking activities.

**Responsibilities:** - Handle notification events. - Send relevant
transaction and account notifications. - Support asynchronous
notification processing.

------------------------------------------------------------------------

## 🚀 Key Features

-   **Microservices Architecture:** Independent services with clearly
    separated responsibilities.
-   **Account Management:** Account creation, account lookup, balance
    retrieval and account blocking.
-   **Internal Fund Transfers:** Transfer funds between accounts managed
    by the system.
-   **Transaction History:** Retrieve transaction details and
    account-wise transaction history.
-   **OTP Verification:** Verify transactions using an OTP.
-   **Fraud Detection:** Validate transactions asynchronously using
    Kafka-based event communication.
-   **Saga Pattern:** Coordinate distributed transfer operations and
    compensating actions.
-   **External Payments:** Integrate Razorpay for payment order creation
    and payment processing.
-   **Webhook Handling:** Process payment gateway notifications and
    status updates.
-   **Kafka Messaging:** Enable asynchronous communication between
    services.
-   **Redis Caching:** Improve data retrieval performance through
    caching.
-   **REST APIs:** Expose service operations through RESTful endpoints.
-   **Centralized Routing:** Route client requests through the API
    Gateway.
-   **Notifications:** Send notifications for relevant banking
    activities.
-   **Global Exception Handling:** Return consistent error messages and appropriate HTTP statuses for handled account exceptions.
-   **HTML Email Messages:** Send styled banking notifications for transactions and OTP verification.
-   **Automatic Expiry Refund:** Refund the sender when a transfer remains pending after its OTP verification deadline.

## 🔄 Internal Fund Transfer Workflow

The internal fund transfer workflow is coordinated by the Transaction
Service.

1.  A customer initiates a transfer by sending a request to the
    Transaction Service.
2.  The Transaction Service starts the transfer workflow and calls the
    Account Service to deduct the amount from the sender's account.
3.  After initiating the transaction, the Transaction Service publishes
    a transaction event to Apache Kafka.
4.  The Fraud Detection Service consumes the event and evaluates the
    transaction using its fraud detection rules.
5.  The Fraud Detection Service publishes the validation result to
    Kafka.
6.  The Transaction Service consumes the result and decides how the
    workflow should proceed.
7.  If the transaction is approved, the Transaction Service coordinates
    crediting the receiver's account through the Account Service and
    updates the transaction status.
8.  If the transaction is rejected due to fraud, the Transaction Service
    initiates the appropriate compensating action, such as refunding the
    sender's account.
9.  If verification is required, the transaction remains pending until the customer verifies the OTP or the deadline expires.
10. The Notification Service handles relevant notifications.

``` text
Customer
   |
   | Initiate Transfer
   v
Transaction Service
   |
   | Deduct sender balance
   v
Account Service
   |
   | Publish transaction event
   v
Apache Kafka
   |
   v
Fraud Detection Service
   |
   | Validate transaction
   |
   | Publish validation result
   v
Apache Kafka
   |
   v
Transaction Service
   |
   +---- Approved ----> Account Service: Credit receiver
   |                         |
   |                         v
   |                  Mark transaction successful
   |
   +---- Rejected ----> Compensating action: Refund sender
                             |
                             v
                      Update transaction status

   Notification Service: Send relevant notifications
```


### OTP Verification and Automatic Expiry Refund

When fraud validation requires additional verification, the Transaction Service changes the transaction status to `PENDING_VERIFICATION`, generates an OTP, and stores the OTP in Redis with a configured time-to-live. The verification deadline is also persisted with the transaction so it can be checked independently of Redis.

- **Valid OTP before expiry:** Complete the transaction and continue the transfer workflow.
- **Invalid OTP:** Apply the configured fraud response and compensate the transfer by refunding the sender.
- **No verification before expiry:** A scheduled job checks for transactions that are still `PENDING_VERIFICATION` and whose persisted verification deadline has passed. It initiates the compensation flow, refunds the sender, updates the transaction status, and publishes a refund notification event.

The scheduler rechecks transaction status before refunding, so a transaction that has already been completed or otherwise processed is skipped. The OTP is short-lived in Redis; the persisted deadline allows the application to identify abandoned verification attempts.
## 💳 External Payment Workflow

External payments are handled independently by the Payment Service using
Razorpay.

1.  The customer initiates an external payment.
2.  The request reaches the Payment Service through the API Gateway.
3.  The Payment Service creates a payment order using the Razorpay API.
4.  The customer completes the payment through the payment gateway flow.
5.  The Payment Service verifies the payment details.
6.  Razorpay webhook notifications can be received by the Payment
    Service to process payment status updates.
7.  The Payment Service updates the payment status based on the
    verification and gateway response.

``` text
Customer
   |
   | Initiate external payment
   v
API Gateway
   |
   v
Payment Service
   |
   | Create payment order
   v
Razorpay
   |
   | Customer completes payment
   v
Razorpay
   |
   | Payment response / webhook
   v
Payment Service
   |
   | Verify and update payment status
   v
Payment Result
```

> **Note:** Razorpay is used for external payment processing. Internal
> account-to-account transfers are coordinated separately by the
> Transaction Service.

## 🔁 Distributed Transaction Management — Saga Pattern

The Saga Pattern is used to manage distributed operations involved in
internal fund transfers.

Since each microservice manages its own operations, a single database
transaction cannot directly provide atomicity across all services. The
Saga approach coordinates a sequence of local transactions and uses
compensating actions when a workflow cannot be completed.

### Example: Internal Fund Transfer

  -----------------------------------------------------------------------
  Stage                   Operation               Service
  ----------------------- ----------------------- -----------------------
  Step 1                  Deduct amount from      Account Service
                          sender                  

  Step 2                  Initiate transaction    Transaction Service
                          validation              

  Step 3                  Validate transaction    Fraud Detection Service

  Step 4                  Credit receiver if      Account Service
                          approved                

  Compensation            Refund sender if the    Account Service,
                          workflow is rejected    coordinated by
                                                  Transaction Service
  -----------------------------------------------------------------------

This approach helps the application handle failures and maintain
consistency across distributed services.

## 🛠️ Technology Stack

  Category                          Technology
  --------------------------------- ----------------------
  Programming Language              Java
  Backend Framework                 Spring Boot
  Architecture                      Microservices
  API Gateway                       Spring Cloud Gateway
  Messaging / Event Streaming       Apache Kafka
  Caching                           Redis
  Database                          MySQL
  External Payment Gateway          Razorpay
  API Communication                 REST APIs
  Distributed Transaction Pattern   Saga Pattern
  Build Tool                        Maven
  Containerization                  Docker

## 📋 Prerequisites

Before running the application, ensure that the following tools and
services are available:

-   Java Development Kit (JDK) compatible with the project
    configuration.
-   Apache Maven.
-   MySQL Server.
-   Redis Server.
-   Apache Kafka.
-   Docker and Docker Compose, if using the provided container
    configuration.
-   Razorpay account and API credentials for testing external payments.

Check the project's individual `pom.xml` files and service configuration
to confirm the exact Java and dependency versions.

## ⚙️ Getting Started

### 1. Clone the Repository

``` bash
git clone https://github.com/niteshkumarsaini/Digital-Banking-System.git
cd Digital-Banking-System
```

### 2. Configure MySQL

Start MySQL and create the databases required by the services.

The database names and connection details must match the configuration
in each service's `application.yml` or `application.properties` file.

Example SQL:

``` sql
CREATE DATABASE account_db;
CREATE DATABASE transaction_db;
CREATE DATABASE fraud_db;
CREATE DATABASE payment_db;
```

> Adjust the database names according to the actual service
> configurations in your repository.

### 3. Start Redis

Make sure Redis is running and accessible using the host and port
configured in the application.

For a local Redis installation, the default connection is commonly:

``` text
Host: localhost
Port: 6379
```

### 4. Start Apache Kafka

Start your Kafka broker using your local Kafka installation or the
Docker Compose configuration provided in the repository.

Ensure that the Kafka bootstrap server configured in each microservice
points to the running broker.

### 5. Configure Application Properties

Update the configuration files of the individual microservices with your
local database, Redis, Kafka, and Razorpay settings.

Typical configuration values include:

-   MySQL URL, username and password.
-   Redis host and port.
-   Kafka bootstrap server.
-   Razorpay API key and secret.
-   Service ports and inter-service URLs.

Use environment variables or a local, uncommitted configuration file for
credentials. Do not commit API secrets or passwords to GitHub.

### 6. Build the Services

Build each microservice from its own directory using Maven:

``` bash
mvn clean install
```

If the repository contains a root Maven project that builds all modules,
run the command from the repository root. Otherwise, execute it
separately inside each service directory.

### 7. Run the Services

Start the infrastructure dependencies first:

1.  MySQL
2.  Redis
3.  Apache Kafka

Then start the application services in the order required by their
configurations:

1.  Account Service
2.  Transaction Service
3.  Fraud Detection Service
4.  Payment Service
5.  Notification Service
6.  API Gateway

Run each service from its project directory:

``` bash
mvn spring-boot:run
```

Alternatively, build the service and run its generated JAR:

``` bash
java -jar target/<application-name>.jar
```

Use the actual service directory, JAR name and configured ports from
your repository.

### 8. Docker Compose

If your repository includes a `docker-compose.yml` file for the required
infrastructure or application services, you can start the configured
containers with:

``` bash
docker compose up -d
```

To inspect running containers:

``` bash
docker compose ps
```

To view logs:

``` bash
docker compose logs -f
```

To stop the containers:

``` bash
docker compose down
```

The exact services started by Docker Compose depend on the contents of
your compose file.

------------------------------------------------------------------------

## 🔐 Configuration

The application requires service-specific configuration for database
connections, Kafka, Redis, service URLs and payment gateway credentials.

Example environment variable names:

``` properties
# Database
DB_URL=jdbc:mysql://localhost:3306/your_database
DB_USERNAME=your_username
DB_PASSWORD=your_password

# Redis
REDIS_HOST=localhost
REDIS_PORT=6379

# Kafka
KAFKA_BOOTSTRAP_SERVERS=localhost:9092

# Razorpay
RAZORPAY_KEY_ID=your_razorpay_key_id
RAZORPAY_KEY_SECRET=your_razorpay_key_secret
```

These are illustrative environment variable names. Map them to the
property names actually used by your Spring Boot configuration.

**Security reminder:** Never publish real Razorpay credentials, database
passwords, access tokens, or other secrets in your repository. Use test
credentials for development.

## 🌐 API Endpoints

The following endpoints are based on the controller implementations.

### Account Service

Base path: `/api/v1/accounts`

  -----------------------------------------------------------------------------------------------------------
  Method                  Endpoint                                                    Description
  ----------------------- ----------------------------------------------------------- -----------------------
  POST                    `/api/v1/accounts`                                          Create a bank account

  GET                     `/api/v1/accounts/{accountNumber}`                          Retrieve account
                                                                                      details

  GET                     `/api/v1/accounts/{accountNumber}/balance`                  Retrieve account
                                                                                      balance

  PUT                     `/api/v1/accounts/{accountNumber}/block`                    Block an account

  PUT                     `/api/v1/accounts/{accountNumber}/deduct?amount={amount}`   Deduct an amount

  PUT                     `/api/v1/accounts/{accountNumber}/credit?amount={amount}`   Credit an amount
  -----------------------------------------------------------------------------------------------------------

### Transaction Service

Base path: `/api/v1/transactions`

  ---------------------------------------------------------------------------------------------------------
  Method                  Endpoint                                                  Description
  ----------------------- --------------------------------------------------------- -----------------------
  POST                    `/api/v1/transactions/transfer`                           Initiate an internal
                                                                                    fund transfer

  GET                     `/api/v1/transactions/{transactionId}`                    Retrieve transaction
                                                                                    details

  GET                     `/api/v1/transactions/account/{accountNumber}`            Retrieve account
                                                                                    transaction history

  POST                    `/api/v1/transactions/{transactionId}/verify?otp={otp}`   Verify transaction OTP
  ---------------------------------------------------------------------------------------------------------

The API Gateway routes requests to the appropriate service according to
its configured routes.

> Payment Service and Notification Service endpoints are not listed here
> because their exact controller mappings are not included in this
> README.


## 🛡️ Exception Handling and API Errors

The Account Service uses a global exception handler (`@RestControllerAdvice`) to map known account exceptions to HTTP responses with an error body. For example, a missing account returns `404 Not Found`, while an account that already exists returns `409 Conflict`. Invalid account state and insufficient-balance errors return a client error response. This keeps API errors consistent and gives clients a meaningful message and status.
## 📨 Event-Driven Communication

Apache Kafka is used for asynchronous communication between the
Transaction Service and Fraud Detection Service.

The event-driven flow works as follows:

1.  The Transaction Service publishes a transaction event after
    initiating the transfer workflow.
2.  The Fraud Detection Service consumes the event.
3.  The Fraud Detection Service validates the transaction.
4.  The Fraud Detection Service publishes a fraud validation result.
5.  The Transaction Service consumes the result and continues or
    compensates the transfer workflow.

This design reduces direct synchronous dependencies between transaction
processing and fraud validation.

## ✉️ Email Notifications

The Notification Service consumes notification events asynchronously and sends HTML-formatted emails. The message content is embedded in the notification message definitions, allowing transaction alerts and verification notifications to use a consistent bank-style presentation without separate template files.

## ⚡ Caching and OTP Storage with Redis

Redis is used as a caching layer to support faster data retrieval and
reduce repeated database access.

The application can retrieve frequently accessed data from Redis where
caching is configured, helping improve response time and reduce database
load.

## 📁 Project Structure

The repository is organized around independent microservice projects. A
simplified logical structure is shown below; actual directory names may
differ.

``` text
Digital-Banking-System/
│
├── api-gateway/
│
├── account-service/
│
├── transaction-service/
│
├── fraud-detection-service/
│
├── payment-service/
│
├── notification-service/
│
├── docker-compose.yml
│
└── README.md
```

Each microservice contains its own application code, configuration and
Maven build file.

## 🔮 Future Enhancements

Potential areas for further development include:

-   Add centralized authentication and authorization.
-   Add service discovery and centralized configuration.
-   Improve observability with distributed tracing and centralized
    logging.
-   Add comprehensive unit and integration tests.
-   Add circuit breakers and retry mechanisms for inter-service
    communication.
-   Strengthen idempotency and duplicate payment handling.
-   Add API documentation using OpenAPI / Swagger.
-   Add CI/CD automation for build and deployment.

------------------------------------------------------------------------

## 🧪 Development Notes

- The API paths documented below are based on the Account Controller and Transaction Controller implementations shared for this project.
- Service ports, Kafka topic names, database names, and exact environment-variable bindings should be taken from the current service configuration files.
- The Docker Compose commands apply to the services actually defined in the repository's `docker-compose.yml`.
- Use Razorpay test mode while developing and testing payment flows.

---

## 👨‍💻 Author


**Nitesh Kumar**

-   GitHub: [niteshkumarsaini](https://github.com/niteshkumarsaini)

------------------------------------------------------------------------

---

<div align="center">

**Built with ☕ Java and Spring Boot**

If you find this project useful, consider giving the repository a ⭐ on GitHub.

</div>





