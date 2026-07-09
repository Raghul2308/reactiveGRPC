# Reactive gRPC Payment Service

A high-performance payment processing service built with Spring Boot 3, gRPC, and reactive programming. Uses R2DBC for non-blocking single payment operations and JPA with batch inserts for bulk processing.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 3.3.4 |
| API | gRPC + Protobuf |
| Reactive DB | R2DBC (MySQL) |
| Bulk DB | JPA + HikariCP (MySQL) |
| Metrics | Micrometer + Prometheus |

---

## Project Structure

```
src/main/
├── java/com/pac/reactive_grpc/
│   ├── config/
│   │   └── JPAConfig.java          # DataSource, EntityManagerFactory, TransactionManager
│   ├── model/
│   │   ├── Payment.java            # R2DBC entity
│   │   └── PaymentJPA.java         # JPA entity (used for bulk inserts)
│   ├── repository/
│   │   └── PaymentRepository.java  # Reactive CRUD repository (R2DBC)
│   ├── service/
│   │   └── PaymentGrpcService.java # gRPC service implementation
│   └── Util/
│       ├── PayloadGenerator.java   # Builds bulk gRPC request payloads
│       └── PaymentLoadTester.java  # Standalone load test client
├── proto/
│   └── payment.proto               # gRPC service and message definitions
└── resources/
    └── application.properties
```

---

## gRPC API

Defined in [`src/main/proto/payment.proto`](src/main/proto/payment.proto). Server runs on port `9091`.

### RPCs

| RPC | Request | Response | Description |
|---|---|---|---|
| `ProcessPayment` | `InitiatePaymentRequest` | `Payment` | Saves payment as `PENDING`, returns immediately, updates to `COMPLETED` async in background |
| `BulkProcessPayment` | `BulkInitiatePaymentRequest` | `BulkPaymentResponse` | Batch inserts multiple payments using JPA EntityManager with `rewriteBatchedStatements` |
| `ClearAllPayments` | `Empty` | `Empty` | Deletes all payment records and resets the ID counter |

### Messages

```protobuf
message Payment {
    string id             = 1;
    double amount         = 2;
    string currency       = 3;
    string payment_method = 4;
    string status         = 5;  // PENDING, COMPLETED, FAILED
}

message InitiatePaymentRequest {
    double amount         = 1;
    string currency       = 2;
    string payment_method = 3;
}

message BulkInitiatePaymentRequest {
    repeated InitiatePaymentRequest requests = 1;
}
```

---

## How It Works

### Single Payment (`ProcessPayment`)
1. Saves payment with status `PENDING` via R2DBC
2. Returns the response to the client immediately
3. Fires a background task on `Schedulers.boundedElastic()` to update status to `COMPLETED`

### Bulk Payment (`BulkProcessPayment`)
1. Receives a batch of payment requests
2. Persists all rows using `EntityManager.persist()` in a single transaction
3. One flush at the end — sends a single multi-row `INSERT` to MySQL (via `rewriteBatchedStatements=true`)
4. Returns all inserted payments in one response

---

## Setup

### Prerequisites
- Java 21
- Maven 3.8+
- MySQL running on `localhost:3306`
- A database named `grpc-db`

### Configuration

Update `src/main/resources/application.properties` with your credentials:

```properties
spring.r2dbc.url=r2dbc:mysql://localhost:3306/grpc-db
spring.r2dbc.username=your-username
spring.r2dbc.password=your-password

spring.datasource.url=jdbc:mysql://localhost:3306/grpc-db?rewriteBatchedStatements=true
spring.datasource.username=your-username
spring.datasource.password=your-password
```

### Build & Run

```bash
# Build and generate protobuf sources
mvn clean compile

# Run the application
mvn spring-boot:run
```

The gRPC server starts on port `9091` and the HTTP server (metrics) on port `8080`.

---

## Load Testing

`PaymentLoadTester` is a standalone gRPC client that stress-tests the `BulkProcessPayment` endpoint and prints detailed metrics. It automatically cleans up all test data after the run.

**Default config:** 100 batches × 72 payments = 7,200 total payments

Run it directly from your IDE, or:

```bash
mvn exec:java -Dexec.mainClass="com.pac.reactive_grpc.Util.PaymentLoadTester"
```

### Sample Output

```
--- Starting Bulk Load Test: 7200 total payments in 100 batches ---
Sending request 1 (Request size: 2.04 KB)... Received response in 85.23 ms
...
Total time:              1.12 seconds
Total Payments Sent:     7200
Successful Requests:     100
Failed Requests:         0
------------------------------------
RequestThroughput:       89.43 Requests per second
PaymentThroughput:       6439.12 payments per second
Avg. Latency (per Req):  87.45 ms
------------------------------------
Total Data Sent:         203.91 KB
Total Data Received:     302.34 KB

Cleaning up test data...
All payment records deleted.
```

---

## Metrics

Exposed at `http://localhost:8080/actuator/prometheus`

| Metric | Description |
|---|---|
| `payment.requests.received` | Total incoming gRPC payment requests |
| `payment.background.success` | Payments successfully completed in background |
| `payment.background.failed` | Payments that failed in background processing |
