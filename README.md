# inkomoko-integration-pipeline

Scalable, event-driven systems integration pipeline (assessment-ready) using **Java 21 + Spring Boot 3** as **producers**, **RabbitMQ** as the **message broker**, and **Python 3** as **consumers**.

This repository is intentionally production-oriented in structure and reliability patterns, but kept assessment-appropriate (clean, readable, minimal dependencies, runs locally).

## Overview

Many integration scenarios need to synchronize data from multiple upstream systems (e.g., CRM + Inventory) into a downstream analytics platform. This project demonstrates a **polyglot, message-driven integration** approach that:

- Provides upstream **mock APIs** (CRM and Inventory) in Spring Boot
- Periodically **fetches** those APIs and publishes **durable JSON events** to RabbitMQ
- Asynchronously **consumes** events in Python, **temporarily stores** them, **merges** them into a single payload, and forwards to a mock analytics sink
- Implements **retry** and **idempotency** for reliability

## Architecture

### High-level diagram

- **Image (for GitHub viewers)**: `docs/architecture-diagram.png`
- **Text (for quick scan / terminals)**: ASCII diagram below.

### ASCII architecture diagram

```
                 (same Spring Boot app)
  +-----------------------------------------------+
  | Java 21 / Spring Boot 3                       |
  |                                               |
  |  Mock CRM API            Mock Inventory API   |
  |  GET /customers          GET /products        |
  |  POST /customers                              |
  |       |                      |                |
  |       v                      v                |
  |  CustomerProducerService  InventoryProducerService
  |       |                      |                |
  |       +---------- publish JSON events --------+
  +---------------------------|-------------------+
                              v
                     +-------------------+
                     | RabbitMQ (local)  |
                     | durable queues:   |
                     | - customer_data   |
                     | - inventory_data  |
                     +---------|---------+
                               v
                     +-------------------+
                     | Python 3 Consumer |
                     | - async consume   |
                     | - store latest    |
                     | - merge payload   |
                     | - idempotency key |
                     | - retry analytics |
                     +---------|---------+
                               v
                     +-------------------+
                     | Analytics sink    |
                     | log OR HTTP POST  |
                     +-------------------+
```

### Message contracts (high-level)

- **Customer queue**: envelope with `eventType=CUSTOMER_SNAPSHOT` and a `customers` array.
- **Inventory queue**: envelope with `eventType=INVENTORY_SNAPSHOT` and an `inventory` object.
- **Merged payload** (Python side): contains both envelopes plus an `idempotencyKey`.

## Technology stack

- **Java 21**, **Spring Boot 3**
  - `spring-boot-starter-web` (mock REST APIs)
  - `spring-boot-starter-amqp` (RabbitMQ)
  - `spring-retry` + `spring-aspects` (retry)
  - `spring-boot-starter-actuator` (health/info)
- **RabbitMQ** (localhost:5672)
- **Python 3**
  - `pika` (async consumer)
  - `requests` (optional analytics HTTP POST)
- **GitHub Actions** CI (bonus)

## Assignment mapping (what this covers)

This implementation maps directly to the “Systems Integration Specialist” assignment tasks:

- **Task 1 (Mock API setup)**:
  - REST mock endpoints implemented: `GET /customers`, `POST /customers`, `GET /products`
  - SOAP `AddCustomer` is implemented via Spring-WS (`/ws` with WSDL at `/ws/customers.wsdl`); the assignment treats SOAP as optional, but this solution demonstrates both REST and SOAP for the CRM system.
- **Task 2 (Java Producers)**:
  - Two producers fetch mock CRM/Inventory data and publish to RabbitMQ durable queues:
    - `customer_data`
    - `inventory_data`
  - Retry with backoff is implemented via Spring Retry (`@Retryable`).
- **Task 3 (Python Consumers)**:
  - Async consumption from both queues
  - Temporary storage, merge, idempotency (hash key), retry + logging
  - Forwarding to Analytics sink via REST POST **or** log-only mode
- **Task 4 (Scalability)**:
  - Discussed in “Scalability strategy” and “Scaling to 10+ systems”.
- **Task 5 (Polyglot integration concept)**:
  - Covered in “Polyglot Java + Python integration”.
- **Task 6 (Testing & reliability)**:
  - Testing strategy and what to mock is documented below (kept light for assessment scope).
- **Task 7 (Stretch goals)**:
  - Some are implemented via configuration + retry; the rest are discussed as extensions.

## Repository structure

The implementation follows the required structure:

```
inkomoko-integration-pipeline/
├── java-producer/
├── python-consumer/
├── .github/workflows/ci.yml
└── README.md
```

## How to run locally

This guide uses **port `8081`** for the Spring Boot app to avoid common conflicts with other local services already bound to `8080`.

### 1) Start RabbitMQ

If you already have RabbitMQ locally running on `localhost:5672` (for example via Homebrew, apt, or a native installer), you can **skip Docker entirely** and just reuse that instance.

Using Docker (optional, easiest one-liner):

```bash
docker run --rm -it \
  -p 5672:5672 -p 15672:15672 \
  --name rabbitmq \
  rabbitmq:3-management
```

- Management UI: `http://localhost:15672` (user/pass: `guest` / `guest`)

### 2) Run the Java producer + mock APIs (Spring Boot)

```bash
cd inkomoko-integration-pipeline/java-producer
mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081
```

The app exposes:

- `GET http://localhost:8081/customers`
- `POST http://localhost:8081/customers`
- `GET http://localhost:8081/products`

### 2b) OpenAPI / Swagger UI for REST APIs

To explore and test the REST mock APIs (`/customers`, `/products`) via a browser:

- **Swagger UI**: `http://localhost:8081/swagger-ui.html`
- **Raw OpenAPI JSON**: `http://localhost:8081/v3/api-docs`

From Swagger UI you can:
- Inspect the request/response schemas generated from the Spring MVC controllers.
- Execute `GET /customers`, `POST /customers`, and `GET /products` without using `curl`.

### SOAP (AddCustomer)

The assignment mentions a CRM SOAP call **AddCustomer**. This project implements it with Spring-WS.

- **SOAP endpoint**: `POST http://localhost:8081/ws`
- **WSDL**: `GET http://localhost:8081/ws/customers.wsdl`
**Note**: Swagger UI only supports REST APIs. For SOAP testing, use:
- **HTML test client**: `http://localhost:8081/soap-test.html` (browser-based form)
- **curl** (command line, see below)
- **SoapUI** or **Postman** (import WSDL from `/ws/customers.wsdl`)

1) Fetch the WSDL (quick check):

```bash
curl -s "http://localhost:8081/ws/customers.wsdl" | head
```

2) Call **AddCustomer** via SOAP:

```bash
curl -s -X POST "http://localhost:8081/ws" \
  -H "Content-Type: text/xml; charset=utf-8" \
  -d '<?xml version="1.0" encoding="UTF-8"?>
<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"
                  xmlns:tns="http://localhost/integration/soap">
  <soapenv:Header/>
  <soapenv:Body>
    <tns:AddCustomerRequest>
      <tns:fullName>Soap User</tns:fullName>
      <tns:email>soap.user@example.com</tns:email>
      <tns:country>RW</tns:country>
    </tns:AddCustomerRequest>
  </soapenv:Body>
</soapenv:Envelope>'
```

Expected:
- SOAP response containing `customerId`, `fullName`, `email`, `country`, `createdAt`.
- The created customer will also appear in `GET http://localhost:8081/customers` (SOAP and REST share the same in-memory store).

### Sample payloads

Create a customer via **Swagger UI**: open `http://localhost:8081/swagger-ui.html`, use **POST /customers** with a JSON body (e.g. `fullName`, `email`, `country`).

It also runs scheduled producers that fetch the mock APIs and publish JSON messages to RabbitMQ queues:

- `customer_data`
- `inventory_data`

### 3) Run the Python consumer

In a second terminal:

```bash
cd inkomoko-integration-pipeline/python-consumer
python3 -m venv .venv
source .venv/bin/activate
./.venv/bin/python -m pip install -r requirements.txt
./.venv/bin/python consumer.py
```

Note (macOS/Homebrew): if your shell aliases `python` (or you see `externally-managed-environment` from pip/PEP 668),
always run with the venv interpreter explicitly (`./.venv/bin/python ...`) as shown above.

By default, the consumer forwards merged payloads to an **analytics sink that logs JSON**.

Optional: forward to an HTTP endpoint instead (mock your own service):

```bash
export ANALYTICS_ENDPOINT="http://localhost:9090/analytics/data"
./.venv/bin/python consumer.py
```

### 3b) Python Consumer REST API (Swagger UI)

The Python consumer exposes a REST API with Swagger UI to inspect its state:

- **Swagger UI**: `http://localhost:5001/swagger-ui/` (default port 5001)
- **Root**: `http://localhost:5001/` (redirects to Swagger UI)
- **API Port**: Configure via `export API_PORT=5001` (default: 5001, changed from 5000 to avoid macOS AirPlay conflicts)

Available endpoints:
- `GET /consumer/status` - Consumer health and connection status
- `GET /consumer/latest-merged` - Latest merged payload (customer + inventory)
- `GET /consumer/customer-snapshot` - Latest customer snapshot from queue
- `GET /consumer/inventory-snapshot` - Latest inventory snapshot from queue
- `GET /consumer/idempotency-info` - Idempotency cache size and TTL (for testing idempotency)

**X-Fields (optional):** In Swagger UI you can use the **X-Fields** header to request only specific fields (smaller response). Examples:
- For **GET /consumer/status**: `connected,hasCustomerData,hasInventoryData,idempotencyCacheSize`
- For **GET /consumer/latest-merged**: `customerData,inventoryData,idempotencyKey,mergedAt`

**Note**: Install Flask dependencies first:
```bash
cd python-consumer
source .venv/bin/activate
./.venv/bin/python -m pip install flask flask-restx
./.venv/bin/python consumer.py
```

Then open `http://localhost:5001/swagger-ui/` in your browser to explore and test the API.

### Sample output (successful integration)

Typical logs you should see when all components are running:

- Java producer publishes:
  - `Published customer snapshot to queue=customer_data count=...`
  - `Published inventory snapshot to queue=inventory_data`
- Python consumer receives + forwards:
  - `Received customer message tag=...`
  - `Received inventory message tag=...`
  - `Forwarded merged payload key=...`

## Deliverables checklist (what was implemented)

This section lists the concrete deliverables implemented in this repository (matching the assignment and what was built during the session).

- **Mock APIs (Task 1)**:
  - `GET /customers` returns sample customers
  - `POST /customers` accepts JSON payload and returns created record
  - `GET /products` returns sample inventory snapshot
  - SOAP “AddCustomer” is implemented via Spring-WS and available at `http://localhost:8081/ws` (WSDL at `http://localhost:8081/ws/customers.wsdl`)
- **Java producers (Task 2)**:
  - Fetch CRM and Inventory mock REST APIs via HTTP
  - Publish JSON envelopes to RabbitMQ durable queues:
    - `customer_data`
    - `inventory_data`
  - Retry with backoff using Spring Retry (`@Retryable`)
  - Modular structure (`controller/`, `service/`, `scheduler/`, `config/`)
- **Python consumers (Task 3)**:
  - Async consumption from both queues using `pika` SelectConnection
  - Temporary in-memory storage of latest customer and inventory snapshots
  - Merge into a single JSON payload
  - Idempotency via stable JSON + SHA-256 hash idempotency key (TTL cache)
  - Forward to analytics sink (log by default; REST POST when `ANALYTICS_ENDPOINT` is set)
  - Basic retry/backoff for analytics forwarding + logging
- **RabbitMQ (Task 2/3)**:
  - Durable queues declared
  - JSON messages end-to-end
  - Assumes local broker `localhost:5672`
- **CI (Bonus)**:
  - GitHub Actions builds Java (Java 21) and runs basic Python checks
- **Documentation & code clarity**:
  - Professional README (architecture, diagram, scalability, reliability, polyglot explanation)
  - Javadoc/docstrings added to explain each function/method for review

## Step-by-step verification (how to test it works)

Use this as a practical acceptance test you can run locally.

**Testing REST APIs:** Use **Swagger UI** only (curl not required):
- **Java REST APIs**: `http://localhost:8081/swagger-ui.html` — test `GET /customers`, `POST /customers`, `GET /products`
- **Python consumer API**: `http://localhost:5001/swagger-ui/` — test `GET /consumer/status`, `GET /consumer/latest-merged`, etc.

curl is only used for **SOAP** (AddCustomer), where Swagger does not apply.

### A) Verify Spring Boot mock APIs (Task 1)

1) Start the Java app (port `8081`):

```bash
cd java-producer
mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081
```

2) Test REST endpoints via **Swagger UI** (recommended):

- Open `http://localhost:8081/swagger-ui.html` in your browser.
- Try **GET /customers**, **GET /products**, and **POST /customers** from the UI.

Expected:
- `customers` returns an array
- `products` returns an object with `snapshotAt` and `products[]`
- POST returns a created customer JSON

### A2) Verify SOAP AddCustomer (Task 1)

1) Confirm the WSDL is reachable:

```bash
curl -s "http://localhost:8081/ws/customers.wsdl" | head
```

2) Call the SOAP operation `AddCustomer`:

```bash
curl -s -X POST "http://localhost:8081/ws" \
  -H "Content-Type: text/xml; charset=utf-8" \
  -d '<?xml version="1.0" encoding="UTF-8"?>
<soapenv:Envelope xmlns:soapenv="http://schemas.xmlsoap.org/soap/envelope/"
                  xmlns:tns="http://localhost/integration/soap">
  <soapenv:Header/>
  <soapenv:Body>
    <tns:AddCustomerRequest>
      <tns:fullName>Soap User</tns:fullName>
      <tns:email>soap.user@example.com</tns:email>
      <tns:country>RW</tns:country>
    </tns:AddCustomerRequest>
  </soapenv:Body>
</soapenv:Envelope>'
```

Expected:
- A SOAP response containing `customerId`, `fullName`, `email`, `country`, `createdAt`.
- If you call `GET http://localhost:8081/customers` after this, you should see the new customer in the REST list (shared in-memory store).

### B) Verify RabbitMQ is receiving producer messages (Task 2)

1) Open the RabbitMQ UI: `http://localhost:15672` (guest/guest)
2) Go to **Queues and Streams**
3) Confirm queues exist and are receiving messages:
   - `customer_data`
   - `inventory_data`

Expected:
- “Messages Ready” increases over time if the consumer is not yet running.

### C) Verify Python consumer drains queues, merges, and forwards (Task 3)

1) Run the consumer (recommended on macOS/Homebrew to avoid `python` alias issues):

```bash
cd python-consumer
python3 -m venv .venv
source .venv/bin/activate
./.venv/bin/python -m pip install -r requirements.txt
./.venv/bin/python consumer.py
```

Expected logs:
- `Consuming queue=customer_data`
- `Consuming queue=inventory_data`
- `Received customer message ...`
- `Received inventory message ...`
- `Forwarded merged payload key=...`
- optionally `Idempotency hit; skipping send ...`

Expected RabbitMQ UI behavior:
- “Messages Ready” drops toward 0 as the consumer ACKs messages.

### D) Optional: verify analytics REST POST (instead of log-only)

If you have a mock analytics service listening at `/analytics/data`:

```bash
export ANALYTICS_ENDPOINT="http://localhost:9090/analytics/data"
cd python-consumer
source .venv/bin/activate
./.venv/bin/python consumer.py
```

Expected:
- Consumer logs `Analytics POST succeeded ...`
- Your analytics service receives JSON payloads containing `customerData`, `inventoryData`, and `idempotencyKey`.

## Evaluation criteria and how to verify them

This section maps the official evaluation criteria to what is implemented in the project and shows **exactly how to test each one**.

### Correctness of Java producers and Python consumers (30%)

- **What is implemented**
  - Java producers (`CustomerProducerService`, `InventoryProducerService`) call the mock CRM/Inventory APIs and publish JSON messages to RabbitMQ queues `customer_data` and `inventory_data`.
  - Python consumer (`IntegrationConsumer`) reads from both queues, stores the latest snapshots, merges them, enforces idempotency, and forwards to the analytics sink.
- **How to verify**
  - Run these steps:
    ```bash
    # 1) Start Java producers + mock APIs (port 8081)
    cd java-producer
    mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081

    # 2) Verify mock APIs via Swagger UI (no curl needed)
    open "http://localhost:8081/swagger-ui.html"
    # Try GET /customers, GET /products, POST /customers in the browser

    # 3) Open RabbitMQ UI (queues + message rates)
    open "http://localhost:15672"

    # 4) In a third terminal, run the Python consumer
    cd python-consumer
    python3 -m venv .venv
    source .venv/bin/activate
    ./.venv/bin/python -m pip install -r requirements.txt
    ./.venv/bin/python consumer.py
    # Then open http://localhost:5001/swagger-ui/ to test consumer API
    ```
  - Expected:
    - Java terminal prints “Published customer snapshot …” and “Published inventory snapshot …”.
    - Python terminal prints:
      - `Received customer message tag=...`
      - `Received inventory message tag=...`
      - `Forwarded merged payload key=...`
    - In RabbitMQ UI, queues `customer_data` and `inventory_data` exist and “Messages Ready” stays near `0` while message rates show traffic.

### Data transformation and merging logic 

- **What is implemented**
  - The consumer builds a merged JSON payload:
    - `customerData`: envelope and customers from `customer_data`.
    - `inventoryData`: envelope and inventory snapshot from `inventory_data`.
    - `schemaVersion`, `mergedAt`, and `idempotencyKey` (hash over canonical JSON).
- **How to verify**
  - Run (with consumer already started as above):
    ```bash
    # In the consumer terminal, logs are already streaming.
    # To capture one merged payload to a file:
    ./.venv/bin/python consumer.py | tee merged.log
    ```
  - Then, in another terminal:
    ```bash
    cd python-consumer
    # Extract one JSON line and pretty-print it
    grep "Analytics sink (log only)" merged.log | head -n 1 | \
      sed 's/.*Analytics sink (log only): //' | jq
    ```
  - Expected JSON fields:
    - `customerData.customers[]`
    - `inventoryData.inventory.products[]`
    - `idempotencyKey`
    - `mergedAt`

### Scalability, async processing, retries 

- **What is implemented**
  - Asynchronous processing:
    - Java producers publish to RabbitMQ; Python consumers process asynchronously using `pika`’s `SelectConnection` and `basic_qos` prefetch.
  - Retries:
    - Java producers are annotated with `@Retryable` and use configurable exponential backoff (see `integration.retry.*` in `application.yml`).
    - Analytics client retries HTTP POSTs with exponential backoff on failure.
  - Scalability patterns:
    - Horizontal scaling via multiple consumer instances.
    - Adjustable `PREFETCH`, durable queues, and documented batching strategy.
- **How to verify**
  - **Async / queue buffering**
    ```bash
    # 1) Start Java app (as above), DO NOT start consumer yet
    # 2) After ~30s, check queue depths from RabbitMQ UI
    open "http://localhost:15672"

    # 3) Now start the consumer
    cd python-consumer
    source .venv/bin/activate
    ./.venv/bin/python consumer.py
    ```
    - Expected: “Messages Ready” in RabbitMQ grows when the consumer is stopped and drops toward 0 after the consumer starts.
  - **Java retry (manual negative test)**
    ```bash
    # Temporarily misconfigure CRM base URL
    # (edit java-producer/src/main/resources/application.yml and set integration.crm.base-url to http://localhost:9999)
    cd java-producer
    mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081
    ```
    - Expected: Java logs show repeated failures fetching `/customers` with retry/backoff messages.
  - **Analytics retry (manual negative test)**
    ```bash
    # Point analytics to a non-existing endpoint
    cd python-consumer
    source .venv/bin/activate
    export ANALYTICS_ENDPOINT="http://localhost:9999/analytics/data"
    ./.venv/bin/python consumer.py
    ```
    - Expected: logs like `Analytics send attempt=1 failed ... retrying ...` up to the configured max attempts.

### Clarity of documentation and integration explanation (15%)

- **What is implemented**
  - This README includes:
    - Architecture overview and ASCII diagram.
    - Technology stack, scalability strategy, retry/idempotency explanation.
    - Polyglot integration explanation (why Java for producers, Python for consumers).
    - Step-by-step run and verification instructions.
  - Inline Javadoc/docstrings explain each major class and function.
- **How to verify**
  - Run:
    ```bash
    # Open README in your editor or in the terminal
    cd inkomoko-integration-pipeline
    less README.md
    ```
  - As you follow the README:
    - Use the commands in **How to run locally** and **Step-by-step verification** to drive the system.
    - Open key classes in your IDE (`CustomerProducerService`, `IntegrationConsumer`, `CustomerSoapEndpoint`) to see the Javadoc/docstrings that match the documented behavior.

### Testing & reliability coverage

- **What is implemented**
  - CI pipeline (`.github/workflows/ci.yml`) that:
    - Builds the Java project with Maven (Java 21).
    - Installs Python dependencies.
    - Runs a Python syntax check (`py_compile`) over the consumer modules.
  - Manual test flows:
    - REST and SOAP checks for the mock APIs.
    - RabbitMQ queue inspection for producer correctness.
    - Consumer logs for merge/idempotency/forward correctness.
  - Testing strategy documented in **“Testing approach (what to test and what to mock)”**.
- **How to verify**
  - Locally, run:
    ```bash
    # Java build
    cd inkomoko-integration-pipeline
    mvn -f java-producer/pom.xml -DskipTests package

    # Python syntax check
    python3 -m py_compile python-consumer/*.py 
    ```
  - On GitHub:
    ```bash
    # After pushing to GitHub, open the Actions tab in the browser
    open "https://github.com/<your-username>/inkomoko-integration-pipeline/actions"
    ```
    - Expected: `CI` workflow runs successfully (all steps green).
  - Optionally add unit tests following the strategy in the README:
    - Java: tests for envelope creation and RabbitTemplate interactions.
    - Python: tests for `idempotency_key`, `InMemoryStore.seen_recently`, and `_attempt_merge_and_forward`.

### Bonus features (monitoring, caching, dynamic schema) 

- **What is implemented**
  - **Caching / idempotency**:
    - `InMemoryStore.sent_keys` acts as a lightweight cache to avoid duplicate sends within a TTL window.
  - **Configuration-driven behavior**:
    - Endpoints, scheduler intervals, and retry settings are driven by `application.yml` (`integration.*`, `spring.rabbitmq.*`), making it easy to extend to more systems or adjust behavior without code changes.
  - **Logging**:
    - Structured logs from both Java and Python for producers, consumers, retries, and analytics calls.
- **How to verify**
  - **Idempotency/cache (Swagger + logs)**
    - In Swagger UI (`http://localhost:5001/swagger-ui/`), call **GET /consumer/idempotency-info** to see `idempotencyCacheSize` and TTL. Call again after more messages; cache size increases when new merged payloads are sent.
    - In the consumer terminal, look for: `Forwarded merged payload key=...` and `Idempotency hit; skipping send key=...` when the same payload is processed twice.
  - **Configuration-driven behavior**
    ```bash
    # Edit scheduler frequency
    # (change integration.scheduler.customers.fixed-delay-ms in application.yml)
    cd java-producer
    mvn spring-boot:run -Dspring-boot.run.arguments=--server.port=8081
    ```
    - Expected: producer logs show customer/inventory publish intervals changing according to the new delay.
  - **Logging end-to-end**
    ```bash
    # Java logs (in java-producer terminal)
    # Python logs (in python-consumer terminal)
    # RabbitMQ UI for queue state
    open "http://localhost:15672"
    ```
    - You can follow a record from API → producer → queue → consumer → analytics log using only these commands and open UI.  

## Scalability strategy (10,000+ records/hour)

This assessment implementation is deliberately small, but the patterns align with real scalability:

- **Decoupling via broker**: Producers and consumers scale independently.
- **Durable queues**: events persist across consumer restarts.
- **Horizontal scaling**:
  - Run multiple Python consumer processes/containers in parallel; RabbitMQ distributes messages per queue.
  - Increase `PREFETCH` (consumer) to improve throughput where safe.
- **Batching strategy (easy extension)**:
  - Producers currently publish snapshots; for large volumes you would publish **smaller batches** or per-entity events.
  - Consumers can aggregate on time windows or count thresholds before forwarding to analytics.
- **Backpressure**: RabbitMQ naturally buffers; consumers can be tuned (prefetch, concurrency).

## Scaling to 10+ systems (strategy discussion)

As the number of integrated systems grows, these are typical evolutions:

- **Event-driven inputs**: webhooks, CDC (change data capture), Kafka topics, or scheduled pulls where needed.
- **Bulk processing**: chunked export/import, pagination, parallel fetchers, and batching to meet SLAs (e.g., “inventory export < 5 minutes”).
- **API gateway + governance**: centralized auth, rate limiting, request shaping, and shared observability.
- **Resilience patterns**: timeouts, circuit breakers, retries with jitter, dead-letter queues, and poison-message handling.
- **Integration platforms**: Apache NiFi, MuleSoft, Boomi (useful when integrations become numerous and need non-code configuration/operations).

## Retry, idempotency, reliability

### Idempotency (Python consumer) and how to test it

The consumer computes a **hash-based idempotency key** (SHA-256 over canonical JSON, sorted keys) and keeps an in-memory TTL cache of sent keys. If the same merged payload is processed again (e.g. duplicate message or retry), it logs **"Idempotency hit; skipping send"** and does not forward again.

**How to test idempotency and cache:**

1. Start Java producer, RabbitMQ, and Python consumer.
2. In Swagger UI (`http://localhost:5001/swagger-ui/`), call **GET /consumer/idempotency-info**. Note `idempotencyCacheSize`.
3. Let the consumer process messages for a while (watch logs: "Forwarded merged payload key=...").
4. Call **GET /consumer/idempotency-info** again: `idempotencyCacheSize` should have increased.
5. When the same customer+inventory pair is processed again (e.g. scheduler sends same snapshot), consumer logs **"Idempotency hit; skipping send"** and cache size stays the same (key already in cache).
6. Optional: use **GET /consumer/status** with **X-Fields**: `connected,hasCustomerData,idempotencyCacheSize` to get a smaller response.

### Retry (Java producers)

The producer fetch-and-publish methods are annotated with Spring Retry (`@Retryable`) to handle transient failures:

- HTTP fetch failures (mock API unavailable)
- Broker connectivity issues

Backoff is configurable in `application.yml`.

### Delivery semantics

- RabbitMQ provides at-least-once delivery
- Consumer uses manual ACK/NACK
- Combined with idempotency, the downstream effect is effectively **exactly-once** for the merged payload within the TTL window.

## Polyglot Java + Python integration

This project demonstrates integration across languages by using:

- **JSON** as the cross-language message format
- **RabbitMQ** as the interoperability layer
- Clear separation of responsibilities:
  - Java (enterprise-grade producers, scheduling, retries, API surface)
  - Python (lightweight consumers, data shaping/merge, idempotency, downstream forwarding)

## CI (bonus)

GitHub Actions workflow (`.github/workflows/ci.yml`) performs:

- Maven build for the Spring Boot project
- Python dependency install
- Python syntax check via `py_compile`


## Testing approach (what to test and what to mock)

For an assessment, the highest signal tests are typically:

- **Java producers**:
  - Mock upstream HTTP responses (CRM/Inventory) to verify parsing and envelope creation
  - Mock RabbitTemplate to verify publish calls (queue name + payload shape)
  - Cover failure paths: upstream 5xx/timeouts and verify retries/backoff behavior
- **Python consumer**:
  - Unit test merge/idempotency logic with synthetic messages
  - Mock analytics client to verify send calls and idempotency skips
  - Simulate retry behavior (analytics failures) and ensure it logs/retries appropriately

This repository focuses on the runnable integration and documents the test strategy; adding a full test suite is a straightforward next step.

## Assumptions and trade-offs

- **REST + SOAP**: The CRM is exposed via both REST (`/customers`) and a SOAP `AddCustomer` operation (`/ws`); the assignment allows falling back to REST only, but this implementation includes SOAP to show the full integration option.
- **In-memory consumer storage**: “temporarily store” is implemented as an in-memory latest-snapshot store. In production, you may use Redis, a DB, or a streaming state store.
- **Snapshot events**: The producer publishes snapshots to keep the demo understandable. For high-scale, prefer incremental events or chunked batches.
- **No external analytics service required**: Default analytics sink is logging; HTTP POST is supported via environment variable.

