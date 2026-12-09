# 🏦 Digital Banking System

A **Microservices-Based Digital Banking System** built using Java, Spring Boot, Apache Kafka, Redis, and the Saga Design Pattern.

This project focuses on digital banking operations, distributed service communication, transaction processing, and real-time fraud detection. It demonstrates backend engineering concepts used to build scalable and reliable financial applications.

---

## 🚀 Project Overview

The Digital Banking System is designed around independently structured microservices responsible for different banking operations.

The system aims to provide modularity, service-level separation, asynchronous communication, and reliable transaction workflows.

### ✨ Key Features

- **Account Management:** Manage customer banking accounts and account-related operations.
- **Fund Transfers:** Handle money transfer workflows between accounts.
- **Transaction Management:** Process and track banking transactions.
- **Fraud Detection:** Identify potentially suspicious transactions using amount-based and transaction-velocity checks.
- **Real-Time Messaging:** Use Apache Kafka for asynchronous communication between services.
- **Caching & Fast Counters:** Leverage Redis for fast data access and fraud detection counters.
- **Distributed Transactions:** Apply the Saga Pattern to coordinate workflows across multiple services.
- **Notifications:** Dedicated notification service for banking-related updates.
- **API Gateway:** Central entry point for communication with backend services.

---

## 🏗️ Microservices Architecture

The application is divided into six independent services:

| Service | Responsibility |
|---|---|
| Account Service | Account management and account operations |
| API Gateway | Centralized API entry point |
| Fraud Detection Service | Transaction risk and fraud checks |
| Notification Service | Banking notifications |
| Payment Service | Payment processing |
| Transaction Service | Transaction management and processing |

---

## 🛠️ Technology Stack

| Technology | Purpose |
|---|---|
| Java | Core programming language |
| Spring Boot | Backend application development |
| Spring Data JPA | Database interaction |
| Apache Kafka | Asynchronous messaging |
| Redis | In-memory data storage and counters |
| Spring Cloud Gateway | API Gateway |
| MySQL / Database | Persistent data storage (configure as applicable) |
| Maven | Dependency and build management |
| Git & GitHub | Version control |

**Design Patterns & Concepts:**
- Microservices Architecture
- Saga Design Pattern
- Event-Driven Architecture
- Distributed Transaction Management
- RESTful APIs
- Fraud Detection and Velocity Checking

---

## 🔍 Fraud Detection Mechanism

The Fraud Detection Service implements transaction-monitoring logic to identify unusual payment behavior.

### 1. Transaction Velocity Check

- Maintains transaction counters using Redis.
- Tracks the number of transactions associated with an account.
- Uses Redis key expiration to maintain a time-based counting window.
- Flags accounts that exceed configured transaction limits.

### 2. Amount-Based Fraud Detection

- Maintains an average transaction amount for each account.
- Calculates a suspicious transaction threshold using a configurable multiplier.
- Compares incoming transaction amounts against the threshold.
- Flags unusually high-value transactions for further evaluation.

---

## 🔄 Transaction Management

The system uses the Saga Design Pattern to coordinate distributed transaction workflows across multiple services.

The approach focuses on managing service-level operations and handling failures during distributed business processes.

Apache Kafka supports asynchronous communication between services, helping decouple service interactions.

---

## 📁 Project Structure

```text
digital-banking-system/
│
├── account-service/
│
├── api-gateway/
│
├── fraud-detection-service/
│
├── notification-service/
│
├── payment-service/
│
├── transaction-service/
│
├── docker-compose.yaml
│
├── .gitignore
│
└── README.md
```

---

## ⚙️ Prerequisites

Before running the application, make sure you have:

- Java JDK 17 or your configured project JDK
- Maven
- Apache Kafka
- Redis
- MySQL or the configured database
- Git
- An IDE such as Spring Tool Suite or IntelliJ IDEA

---

## ▶️ Getting Started

### 1. Clone the repository

```bash
git clone https://github.com/niteshkumarsaini/Digital-Banking-System.git
```

### 2. Navigate to the project

```bash
cd Digital-Banking-System
```

### 3. Configure dependencies

Make sure Kafka, Redis, and the configured database are running.

Update each microservice's application configuration with the appropriate database credentials, broker addresses, and Redis connection settings.

### 4. Build the microservices

Navigate into each service directory and execute:

```bash
mvn clean install
```

### 5. Run the services

Start the infrastructure dependencies and then launch the microservices according to their configuration and port requirements.

---

## 🎯 Learning Objectives

This project demonstrates practical implementation of:

- Building distributed backend applications using Spring Boot.
- Designing independent microservices.
- Implementing asynchronous communication using Kafka.
- Using Redis for high-speed counters and fraud monitoring.
- Understanding distributed transaction coordination through the Saga Pattern.
- Developing transaction-processing and fraud-detection workflows.
- Structuring maintainable backend applications.

---

## 🚧 Project Status

**Active Development**

The project is being developed incrementally, with major backend services implemented and additional functionality and improvements planned.

---

## 👨‍💻 Author

**Nitesh Kumar**

Java Backend Developer

- GitHub: https://github.com/niteshkumarsaini
- LinkedIn: https://www.linkedin.com/in/niteshkumar--

---

⭐ If you find this project interesting, consider giving the repository a star!
