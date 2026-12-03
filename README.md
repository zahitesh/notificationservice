# Notification Dispatch Service (`notificationservice`)

An event-driven Spring Boot microservice that consumes domain events from **Apache Kafka** (`user.events`, `payment.events`, and `order.status.updated`), dispatches customer email and push alerts through a mock **Amazon SES / SNS** dispatcher (`MOCK_AMAZON_SES` / `MOCK_AMAZON_SES_SNS`), deduplicates replayed events idempotently, and persists a searchable audit log in **MySQL 8.4**.

Built with **Java 21**, **Spring Boot 4.2.0**, **Spring Data JPA**, **MySQL 8.4**, and **Spring Kafka**.

---

## Table of Contents

- [Features](#features)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Database Schema](#database-schema)
- [Consumed Kafka Events & Channels](#consumed-kafka-events--channels)
- [Configuration & Environment Variables](#configuration--environment-variables)
- [Security & User Isolation](#security--user-isolation)
- [Running Locally](#running-locally)
- [API Endpoints Summary](#api-endpoints-summary)
- [cURL Examples](#curl-examples)
- [Error Response Format](#error-response-format)

---

## Features

- **Multi-Topic Kafka Consumption (`NotificationKafkaConsumer`)**:
  - `user.events`: Sends welcome emails (`USER_REGISTERED` -> `WELCOME`) and password reset emails with expiring reset links (`PASSWORD_RESET_REQUESTED` -> `PASSWORD_RESET`).
  - `payment.events`: Sends transaction & receipt confirmation or failure emails (`PAYMENT_CONFIRMED`, `PAYMENT_FAILED`, `PAYMENT_REFUNDED`).
  - `order.status.updated`: Dispatches dual-channel `EMAIL_AND_PUSH` alerts containing order status descriptions and tracking numbers (`ORDER_<STATUS>`).
- **Idempotent Delivery Deduplication**: Prefixes event IDs per topic (`user-<eventId>`, `pay-<eventId>`, `order-<eventId>`) against unique index `notifications.source_event_id` so Kafka retries never send duplicate notifications.
- **Mock Amazon SES / SNS Dispatcher (`MockNotificationDispatcher`)**: Simulates SES email (`MOCK_AMAZON_SES`) and combined SES/SNS email+push (`MOCK_AMAZON_SES_SNS`) delivery with generated `externalMessageId` tracking tokens (`ses-...`, `ses-sns-...`).
- **Notification History REST API (`NotificationController`)**: Query notification history by user (`userId`) or by order number (`orderNumber`).
- **JWT & User-Resource Ownership Enforcement (`ServiceJwtAuthFilter`)**: Protects notification endpoints with HMAC-SHA256 JWT or `X-Internal-Service-Secret` and enforces user isolation on `/api/v1/notifications/user/{userId}`.

---

## Tech Stack

| Component | Technology |
|---|---|
| Language & Runtime | Java 21 |
| Framework | Spring Boot 4.2.0 (`spring-boot-starter-webmvc`, `data-jpa`, `kafka`) |
| Primary Database | MySQL (`notification_service` database via `com.mysql:mysql-connector-j`) |
| Messaging | Apache Kafka (`user.events`, `payment.events`, `order.status.updated`) |
| Build Tool | Gradle (`./gradlew`) |
| Utilities | Lombok |

---

## Project Structure

```text
notificationservice/
├── build.gradle
├── settings.gradle
├── gradlew
└── src/main/
    ├── java/com/hitesh/notificationservice/
    │   ├── NotificationserviceApplication.java
    │   ├── controller/
    │   │   └── NotificationController.java
    │   ├── delivery/
    │   │   └── MockNotificationDispatcher.java
    │   ├── kafka/
    │   │   └── NotificationKafkaConsumer.java
    │   ├── model/
    │   │   └── Notification.java
    │   ├── repository/
    │   │   └── NotificationRepository.java
    │   └── security/
    │       └── ServiceJwtAuthFilter.java
    └── resources/
        └── application.properties
```

---

## Database Schema

Hibernate (`spring.jpa.hibernate.ddl-auto=update`) manages the `notification_service` MySQL database:

### Table: `notifications`

| Column | Type / Constraint | Description |
|---|---|---|
| `id` | `UUID` (PK) | Notification record identifier |
| `source_event_id` | `VARCHAR(128)` (UQ, IDX) | Prefixed Kafka `eventId` (`user-...`, `pay-...`, `order-...`) for deduplication |
| `user_id` | `VARCHAR(128)` (IDX) | Recipient user ID |
| `recipient_email` | `VARCHAR(255)` | Recipient email address |
| `order_number` | `VARCHAR(64)` (IDX) | Associated order number (for payment/order notifications) |
| `channel` | `VARCHAR(32)` | `EMAIL` or `EMAIL_AND_PUSH` |
| `notification_type` | `VARCHAR(64)` | e.g., `WELCOME`, `PASSWORD_RESET`, `PAYMENT_CONFIRMED`, `ORDER_CONFIRMED`, `ORDER_DELIVERED` |
| `subject` | `VARCHAR(255)` | Rendered notification subject |
| `message` | `VARCHAR(1000)` | Rendered message body |
| `provider` | `VARCHAR(64)` | `MOCK_AMAZON_SES` or `MOCK_AMAZON_SES_SNS` |
| `delivery_status` | `VARCHAR(32)` | `SENT` |
| `external_message_id` | `VARCHAR(128)` | Generated provider message reference (`ses-...` / `ses-sns-...`) |
| `created_at` | `Instant` | Timestamp persisted in UTC |

---

## Consumed Kafka Events & Channels

| Kafka Topic | Trigger `eventType` / Payload | `channel` | `notificationType` | Provider |
|---|---|---|---|---|
| `user.events` | `USER_REGISTERED` | `EMAIL` | `WELCOME` | `MOCK_AMAZON_SES` |
| `user.events` | `PASSWORD_RESET_REQUESTED` | `EMAIL` | `PASSWORD_RESET` | `MOCK_AMAZON_SES` |
| `payment.events` | `PAYMENT_CONFIRMED`, `PAYMENT_FAILED`, `PAYMENT_REFUNDED` | `EMAIL` | `<eventType>` | `MOCK_AMAZON_SES` |
| `order.status.updated` | Order milestone updates (`currentStatus`) | `EMAIL_AND_PUSH` | `ORDER_<currentStatus>` | `MOCK_AMAZON_SES_SNS` |

---

## Configuration & Environment Variables

Defined in `src/main/resources/application.properties`:

| Environment Variable | Property | Default | Description |
|---|---|---|---|
| `SERVER_PORT` | `server.port` | `8086` | Service HTTP port |
| `DB_URL` | `spring.datasource.url` | `jdbc:mysql://localhost:3306/notification_service?createDatabaseIfNotExist=true&useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC` | MySQL JDBC URL |
| `DB_USERNAME` | `spring.datasource.username` | `root` | Database username |
| `DB_PASSWORD` | `spring.datasource.password` | `rootpassword` | Database password |
| `JPA_DDL_AUTO` | `spring.jpa.hibernate.ddl-auto` | `update` | Hibernate schema strategy |
| `KAFKA_BOOTSTRAP_SERVERS` | `spring.kafka.bootstrap-servers` | `localhost:9092` | Kafka broker address(es) |
| `KAFKA_CONSUMER_GROUP_ID` | `spring.kafka.consumer.group-id` | `notification-service-group` | Kafka consumer group ID |
| `TOPIC_ORDER_STATUS_UPDATED` | `app.kafka.topics.order-status-updated` | `order.status.updated` | Order status topic |
| `TOPIC_PAYMENT_EVENTS` | `app.kafka.topics.payment-events` | `payment.events` | Payment outcomes topic |
| `TOPIC_USER_EVENTS` | `app.kafka.topics.user-events` | `user.events` | User account events topic |
| `SECURITY_REQUIRE_AUTH` | `app.security.require-auth` | `true` | Enforce JWT / internal secret auth |
| `JWT_SECRET` | `app.security.jwt-secret` | `scaler-ecomm-super-secret-jwt-key-2026` | HMAC-SHA256 JWT secret |
| `INTERNAL_SERVICE_SECRET` | `app.security.internal-service-secret` | `scaler-ecomm-internal-secret-2026` | Trusted internal header secret |

---

## Security & User Isolation

`ServiceJwtAuthFilter` protects all notification endpoints (`OPTIONS /**` is permitted for preflight):

- Provide **either** `Authorization: Bearer <HS256_JWT>` (validated against `JWT_SECRET` and `exp`) **or** `X-Internal-Service-Secret: scaler-ecomm-internal-secret-2026`.
- For `GET /api/v1/notifications/user/{userId}`, Bearer tokens without `ROLE_ADMIN` must match `sub` or `email` equal to `{userId}`; otherwise `403 Forbidden` is returned.

---

## Running Locally

### Prerequisites

- **Java 21**
- **MySQL 8.x** running on `localhost:3306` (`notification_service` created automatically)
- **Apache Kafka** running on `localhost:9092`

### Start MySQL (Example via Docker)

```bash
docker run -d --name notification-mysql \
  -e MYSQL_ROOT_PASSWORD=rootpassword \
  -e MYSQL_DATABASE=notification_service \
  -p 3306:3306 \
  mysql:8.4
```

### Build & Run

```bash
# Build executable JAR
./gradlew clean bootJar

# Start on port 8086
./gradlew bootRun
```

---

## API Endpoints Summary

| Method | Path | Auth | Description |
|---|---|---|---|
| `GET` | `/api/v1/notifications/user/{userId}` | Required | List notifications for a user (newest first) |
| `GET` | `/api/v1/notifications/order/{orderNumber}` | Required | List notifications for an order (chronological ascending) |

---

## cURL Examples

Set shared variables before running examples:

```bash
BASE_URL="http://localhost:8086"
USER_ID="user-123"
ORDER_NUMBER="ORD-20261203-ABC123"
INTERNAL_SECRET="scaler-ecomm-internal-secret-2026"
```

### 1. Get Notifications for a User (with Internal Service Secret)
```bash
curl -sS "${BASE_URL}/api/v1/notifications/user/${USER_ID}" \
  -H "X-Internal-Service-Secret: ${INTERNAL_SECRET}"
```

### 2. Get Notifications for a User (with User Bearer JWT)
```bash
curl -sS "${BASE_URL}/api/v1/notifications/user/${USER_ID}" \
  -H "Authorization: Bearer <YOUR_HS256_JWT_TOKEN>"
```

### 3. Get Notifications for an Order
```bash
curl -sS "${BASE_URL}/api/v1/notifications/order/${ORDER_NUMBER}" \
  -H "X-Internal-Service-Secret: ${INTERNAL_SECRET}"
```

### 4. Sample Response
```json
[
  {
    "id": "b6b8e3d4-92f1-4b2a-9a35-9c2d1f7f0e11",
    "sourceEventId": "pay-e8f9a1b2-3c4d-4e5f-8a9b-1c2d3e4f5a6b",
    "userId": "user-123",
    "recipientEmail": "hitesh@example.com",
    "orderNumber": "ORD-20261203-ABC123",
    "channel": "EMAIL",
    "notificationType": "PAYMENT_CONFIRMED",
    "subject": "Payment update for order ORD-20261203-ABC123: PAYMENT_CONFIRMED",
    "message": "Payment of 599.98 USD confirmed (Txn: TXN-20261203-A1B2C3, Receipt: RCPT-20261203-D4E5F6).",
    "provider": "MOCK_AMAZON_SES",
    "deliveryStatus": "SENT",
    "externalMessageId": "ses-4f9e2b1a8c7d3e",
    "createdAt": "2026-12-03T10:02:15.120Z"
  }
]
```

---

## Error Response Format

| HTTP Status | Trigger |
|---|---|
| `401 Unauthorized` | Missing or expired Bearer JWT and missing `X-Internal-Service-Secret` |
| `403 Forbidden` | Non-admin user requesting `/api/v1/notifications/user/{userId}` for a different user |
