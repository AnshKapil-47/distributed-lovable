<div align="center">

# 🚀 Distributed Lovable

### An AI app builder (a Lovable clone) on Spring Boot microservices and Kubernetes

Describe an app in chat. An LLM writes a **React + Vite + Tailwind** project file by file, the files are saved to object storage through a **Kafka saga**, and the app runs as a **live preview** in a sandboxed Kubernetes pod at its own subdomain.

![Java](https://img.shields.io/badge/Java-21-orange?logo=openjdk)
![Spring Boot](https://img.shields.io/badge/Spring%20Boot-4.0-6DB33F?logo=springboot)
![Spring AI](https://img.shields.io/badge/Spring%20AI-2.0-6DB33F?logo=spring)
![Spring Cloud](https://img.shields.io/badge/Spring%20Cloud-2025.1-6DB33F?logo=spring)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft-231F20?logo=apachekafka)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16%20(pgvector)-4169E1?logo=postgresql)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis)
![MinIO](https://img.shields.io/badge/MinIO-S3-C72E49?logo=minio)
![Stripe](https://img.shields.io/badge/Stripe-Subscriptions-635BFF?logo=stripe)
![Kubernetes](https://img.shields.io/badge/GKE-Kubernetes-326CE5?logo=kubernetes)

</div>

### 🎬 See it working

<a href="https://drive.google.com/file/d/1C5ynFX-fUDOVUohdWmp9pKL0x1H7b6wD/view?usp=sharing"><img src="https://img.shields.io/badge/Watch%20the%20demo%20video-Google%20Drive-4285F4?style=for-the-badge" alt="Watch the demo video on Google Drive"/></a>

<a href="https://drive.google.com/file/d/1C5ynFX-fUDOVUohdWmp9pKL0x1H7b6wD/view?usp=sharing"><img src="Screenshots/ChatPage.png" alt="Distributed Lovable chat page. Click to watch the demo video" width="750"/></a>

---

## Table of Contents

- [What It Does](#what-it-does)
- [Architecture](#architecture)
- [Services](#services)
- [How AI Code Generation Works](#how-ai-code-generation-works)
- [The File-Storage Saga (Kafka)](#the-file-storage-saga-kafka)
- [How Live Previews Work](#how-live-previews-work)
- [Security Model](#security-model)
- [Billing and Plan Limits (Stripe)](#billing-and-plan-limits-stripe)
- [Data Model](#data-model)
- [API Reference](#api-reference)
- [Tech Stack](#tech-stack)
- [Project Structure](#project-structure)
- [Running Locally](#running-locally)
- [Deploying to Kubernetes (GKE)](#deploying-to-kubernetes-gke)
- [CI/CD](#cicd)
- [Design Decisions](#design-decisions)
- [Known Gaps and Roadmap](#known-gaps-and-roadmap)

---

## What It Does

1. **Sign up and pick a plan.** Free tier, or a paid plan through Stripe Checkout.
2. **Create a project.** It starts as a copy of a React + Vite + Tailwind + DaisyUI starter template kept in MinIO.
3. **Chat with the AI.** It reads the files it needs (through tool calling), plans the change, and streams back complete file contents over **Server-Sent Events**.
4. **Files are saved without blocking the chat.** Every generated file becomes a Kafka event. The Workspace Service writes it to MinIO and replies with a success or failure ACK.
5. **Deploy a preview.** A pre-warmed runner pod is claimed, the files are synced into it, Vite starts, and the app goes live at `http://project-<id>.previews.<domain>`.
6. **Work together.** Invite people to a project as `OWNER`, `EDITOR` or `VIEWER`. Every endpoint checks project-level permissions.

---

## Architecture

```mermaid
flowchart TB
    User([Browser]) --> NGINX[NGINX Ingress]

    NGINX -->|doprogram.xyz| FE[Frontend<br/>React]
    NGINX -->|api.doprogram.xyz| GW[API Gateway :8080<br/>JWT check + CORS]
    NGINX -->|*.previews.doprogram.xyz| PX[Preview Proxy<br/>Node.js]

    GW --> ACC[Account Service :9050<br/>/account]
    GW --> WS[Workspace Service :9020<br/>/workspace]
    GW --> INT[Intelligence Service :9030<br/>/intelligence]

    INT -->|Feign: file tree, file content,<br/>permission check| WS
    INT -->|Feign: current plan| ACC
    WS -->|Feign: user lookup, current plan| ACC

    INT -->|Spring AI| LLM[(LLM API<br/>OpenAI-compatible)]
    ACC --> STRIPE[(Stripe)]

    INT -. file-storage-request-event .-> K{{Kafka}}
    K -. file-storage-request-event .-> WS
    WS -. file-store-responses .-> K
    K -. file-store-responses .-> INT

    ACC --> PG[(PostgreSQL / pgvector<br/>account_db · workspace_db · intelligence_db)]
    WS --> PG
    INT --> PG
    WS --> MINIO[(MinIO<br/>projects / starter-projects)]
    WS -->|route:host → podIP| REDIS[(Redis)]
    WS -->|K8s API: claim pod, exec| RUN

    PX -->|lookup route| REDIS
    PX --> RUN

    subgraph previews [namespace: lovable-previews]
        RUN[Runner pool<br/>node:20 + mc syncer]
    end
    RUN -->|mc mirror --watch| MINIO

    CFG[Config Service :8888<br/>Spring Cloud Config] -. config .-> GW
    CFG -.-> ACC
    CFG -.-> WS
    CFG -.-> INT
```

The system uses two Kubernetes namespaces:

- **`lovable-core`**: the gateway, the business services, the config server, the stateful infrastructure (PostgreSQL, Kafka, Redis, MinIO), the frontend, and the preview proxy.
- **`lovable-previews`**: untrusted, AI-generated user apps, kept apart by strict NetworkPolicies.

---

## Services

| Service | Port | Context path | Storage | What it does |
|---|---|---|---|---|
| **api-gateway** | 8080 | — | — | Spring Cloud Gateway (WebFlux). A global JWT filter with a configurable public-route allowlist, plus CORS |
| **account-service** | 9050 | `/account` | `account_db` | Sign-up and login (Spring Security + BCrypt), JWT issuing, Stripe Checkout, Customer Portal, webhooks, subscriptions, plan lookups for other services |
| **workspace-service** | 9020 | `/workspace` | `workspace_db`, MinIO, Redis | Projects, members and roles, file tree and file content, copying the starter template, consuming file-store events, Kubernetes preview deployment |
| **intelligence-service** | 9030 | `/intelligence` | `intelligence_db` | Spring AI chat streaming (SSE), tool calling, file-tree context advisor, parsing LLM output into chat events, token usage tracking, starting the saga |
| **config-service** | 8888 | — | Git repo | Spring Cloud Config Server, backed by the separate `lovable-config-server` repo |
| **discovery-service** | 8761 | — | — | Eureka registry for local development. Turned off on Kubernetes, which uses DNS instead |
| **common-lib** | — | — | — | Shared JAR: JWT `AuthUtil`, `JwtAuthFilter`, a Feign interceptor that forwards the token, shared DTOs, enums, Kafka events, and a global exception handler (as Spring Boot auto-configuration) |
| **k8s/proxy** | 80 | — | Redis | Small Node.js reverse proxy that sends `project-<id>.previews.*` to the right runner pod, with WebSocket support for Vite hot reload |

---

## How AI Code Generation Works

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant I as Intelligence Service
    participant W as Workspace Service
    participant L as LLM
    participant K as Kafka

    C->>I: POST /intelligence/chat/stream {message, projectId}
    I->>W: Feign permission check (EDIT)
    I->>I: Create ChatSession (projectId, userId) if it doesn't exist
    I->>W: FileTreeContextAdvisor: GET file tree
    I->>L: system prompt + FILE_TREE + user message + read_files tool
    L-->>I: tool call read_files(["src/App.tsx", ...])
    I->>W: GET file content (each file)
    I-->>L: file contents
    L-->>I: stream of <message>, <tool>, <file path="..."> chunks
    I-->>C: SSE stream of {text} chunks (live)
    Note over I: when the stream completes (on a boundedElastic thread)
    I->>I: Record token usage, save USER + ASSISTANT messages
    I->>I: LlmResponseParser turns XML into ChatEvents
    I->>K: one FileStoreRequestEvent per <file> (key = project-{id})
```

### Prompt and output protocol

`PromptUtils.CODE_GENERATION_SYSTEM_PROMPT` makes the model act as a React architect working to a strict protocol:

1. **Analyze**: read files through the `read_files` tool, announced with `<tool args="...">`.
2. **Plan**: send `<message phase="planning">` listing exactly which files will change.
3. **Execute**: send each file once, complete, in `<file path="...">`. No placeholders and no partial edits.
4. **Stop**: send a short `<message phase="completed">`.

The prompt also fixes the stack and package versions: React 18, react-router 6, Tailwind v3, Vite settings with `host 0.0.0.0:5173`, relative imports, and no shadcn imports. These rules stop the generated code from breaking inside the preview runner.

### Main parts

| Component | Role |
|---|---|
| `FileTreeContextAdvisor` | A Spring AI `StreamAdvisor` that fetches the project's file tree and adds it as a system message. The model always knows which files exist |
| `CodeGenerationTools.read_files` | A `@Tool` the model can call to fetch file contents from the Workspace Service, so it reads only what it needs |
| `LlmResponseParser` | Uses regex to turn `<message>`, `<file>` and `<tool>` blocks into ordered `ChatEvent`s (`MESSAGE`, `FILE_EDIT`, `TOOL_LOG`). A `THOUGHT` event ("Thought for Ns") is added first |
| `UsageService` | Keeps a `usage_logs` row per user per day with total tokens used |

---

## The File-Storage Saga (Kafka)

The AI service never writes files directly. Each generated file goes through a **request/response saga** with an ACK:

```mermaid
sequenceDiagram
    participant I as Intelligence Service
    participant K as Kafka
    participant W as Workspace Service
    participant M as MinIO

    I->>I: ChatEvent(FILE_EDIT, status=PENDING, sagaId=UUID)
    I->>K: file-storage-request-event {projectId, sagaId, filePath, content, userId}
    K->>W: FileStorageConsumer (group: workspace-group)
    alt sagaId already in processed_events
        W->>K: send the earlier ACK again (idempotent)
    else new event
        W->>M: putObject projects/{projectId}/{path}
        W->>W: upsert project_files row, save processed_events(sagaId)
        W->>K: file-store-responses {sagaId, success, errorMessage}
    end
    K->>I: IntelligenceSagaResponseHandler (group: intelligence-group)
    I->>I: PENDING → CONFIRMED (skip if already handled)
```

| Topic | Producer | Consumer | Payload |
|---|---|---|---|
| `file-storage-request-event` | intelligence-service | workspace-service | `FileStoreRequestEvent(projectId, sagaId, filePath, content, userId)` |
| `file-store-responses` | workspace-service | intelligence-service | `FileStoreResponseEvent(sagaId, success, errorMessage, projectId)` |

What makes the saga safe:

- **Idempotent consumer.** The `processed_events` table, keyed by `sagaId`, stores each saga that has been handled. If Kafka delivers the same event twice, the file is not written again; the earlier ACK is just sent again.
- **Ordering per project.** The message key is `project-{id}`, so all writes for one project go to the same partition and arrive in order.
- **Duplicate ACKs are safe.** The response handler only changes events that are still `PENDING`.

---

## How Live Previews Work

This part takes the most infrastructure.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant W as Workspace Service
    participant K8 as Kubernetes API
    participant P as Runner pod
    participant R as Redis
    participant X as Preview Proxy

    C->>W: POST /workspace/projects/{id}/deploy
    W->>K8: Look for a Running pod with labels project-id={id}, status=busy
    alt pod already running
        W->>R: SET route:project-{id}.previews.domain → podIP:5173 (6 h TTL)
    else
        W->>K8: Find a pod with status=idle, relabel it busy + project-id={id}
        Note over K8: The ReplicaSet no longer matches it and starts a new idle pod
        W->>P: exec (syncer): mc mirror projects/{id}/ → /app
        W->>P: exec (syncer): mc mirror --watch (live sync, in background)
        W->>P: exec (runner): copy cached node_modules, npm install, npm run dev
        W->>P: poll /app/dev.log every 3 s until Vite prints "Local:" (up to 3 min)
        W->>R: SET route:project-{id}.previews.domain → podIP:5173
    end
    W-->>C: {previewUrl: http://project-{id}.previews.domain}
    C->>X: GET project-{id}.previews.domain
    X->>R: GET route:<host>
    X->>P: proxy HTTP + WebSocket (HMR), retry while Vite starts
```

### Warm runner pool

`k8s/infra/runner-pool.yaml` is a Deployment of **pre-warmed runner pods** in the `lovable-previews` namespace. Each pod has:

- an **init container** that runs `npm install` once for common packages (Vite, React, Tailwind, React Router, and others) into a shared `node-cache` volume, so each project installs quickly;
- a **`runner`** container (`node:20-alpine`) that serves the Vite dev server on port 5173;
- a **`syncer`** container (`minio/mc`) that copies the project from MinIO into `/app` and then watches MinIO, so new AI edits reach the running preview within seconds and Vite hot-reloads them.

The Deployment's selector includes `status: idle`. When the Workspace Service relabels a pod as `busy`, that pod **no longer counts toward the ReplicaSet**, so Kubernetes starts a fresh idle pod straight away. The pool refills itself with no custom controller.

### Routing previews

There is no Kubernetes Service or Ingress per preview. A single **wildcard Ingress** (`*.previews.doprogram.xyz`) sends all preview traffic to the Node.js proxy. The proxy looks up `route:<hostname>` in Redis to find the pod's IP. Routes expire after 6 hours.

### Sandboxing

`preview-network-policies.yaml` limits what runner pods can do:

- **Incoming traffic** is allowed only from the preview proxy, on port 5173.
- **Outgoing traffic** is allowed only to DNS, MinIO (port 9000), and the public internet for npm. All private IP ranges (`10/8`, `172.16/12`, `192.168/16`) are blocked, so generated code cannot reach internal services.
- The Workspace Service runs under its own **ServiceAccount**, with a namespaced Role that only allows managing `pods`, `pods/exec`, `pods/log` and `pods/status`.

---

## Security Model

```mermaid
flowchart LR
    A[Client] -->|Bearer JWT| G[API Gateway<br/>GatewayJwtAuthFilter]
    G -->|public routes allowlist<br/>or valid signature| S[Service]
    S --> F[JwtAuthFilter from common-lib<br/>→ JwtUserPrincipal in SecurityContext]
    F --> P["@PreAuthorize('@security.canEditProject(#projectId)')"]
    P -->|workspace: local DB lookup<br/>intelligence: Feign permission check| D{Role has permission?}
```

There are two layers of checks:

1. **At the gateway:** a `GlobalFilter` checks the JWT signature and expiry on every route except those listed under `app.security.public-routes`. Invalid tokens get a JSON `401`.
2. **In each service:** the shared `JwtAuthFilter` parses the token again and builds a `JwtUserPrincipal` (userId, name, username). Method-level `@PreAuthorize` rules then check **project permissions**.

### Project roles

| Role | VIEW | EDIT | DELETE | VIEW_MEMBERS | MANAGE_MEMBERS |
|---|:-:|:-:|:-:|:-:|:-:|
| OWNER | ✅ | ✅ | ✅ | ✅ | ✅ |
| EDITOR | ✅ | ✅ | ✅ | ✅ | ❌ |
| VIEWER | ✅ | ❌ | ❌ | ✅ | ❌ |

The Workspace Service owns membership data, so it answers `@security.*` checks from its own database. The Intelligence Service asks the Workspace Service over Feign (`/internal/v1/projects/{id}/permissions/check`). The user's JWT goes along with the call, forwarded by the common-lib Feign `RequestInterceptor`.

JWTs are signed with HS256. The subject is the username (email), with claims `userId` and `name`, and tokens are valid for 100 minutes. Passwords are hashed with BCrypt.

---

## Billing and Plan Limits (Stripe)

| Flow | Implementation |
|---|---|
| Upgrade | `POST /account/api/payments/checkout {planId}` creates a Stripe Checkout **subscription** session. `user_id` and `plan_id` are stored in its metadata |
| Manage | `POST /account/api/payments/portal` returns a link to the Stripe Customer Portal |
| Webhooks | `POST /account/webhooks/payment` checks the `Stripe-Signature` header, then handles `checkout.session.completed` (create the subscription and save the Stripe customer ID), `customer.subscription.*` (status, period, plan, cancel at period end), `invoice.paid` (renew the period, set ACTIVE) and `invoice.payment.failed` (set PAST_DUE) |
| Limits | Each `Plan` row has `maxProjects`, `maxTokensPerDay`, `maxPreviews` and `unlimitedAi`. The Workspace Service checks `maxProjects` before creating a project (using Feign to get the current plan) |

Stripe subscription statuses are mapped to the shared `SubscriptionStatus` enum: `ACTIVE`, `TRIALING`, `PAST_DUE`, `CANCELED`, `INCOMPLETE`.

---

## Data Model

Each service has its own database on a single **pgvector/PostgreSQL 16** StatefulSet. An init script creates `account_db`, `workspace_db` and `intelligence_db`, each with its own database user.

```mermaid
erDiagram
    %% account_db
    USERS ||--o{ SUBSCRIPTION : has
    PLAN ||--o{ SUBSCRIPTION : "billed as"
    USERS {
        bigint id PK
        varchar username "email"
        varchar password "BCrypt"
        varchar name
        varchar stripe_customer_id UK
        timestamp deleted_at "soft delete"
    }
    PLAN {
        bigint id PK
        varchar name
        varchar stripe_price_id UK
        int max_projects
        int max_tokens_per_day
        int max_previews
        bool unlimited_ai
    }
    SUBSCRIPTION {
        bigint id PK
        varchar stripe_subscription_id
        enum status
        timestamp current_period_start
        timestamp current_period_end
        bool cancel_at_period_end
    }

    %% workspace_db
    PROJECTS ||--o{ PROJECT_MEMBERS : has
    PROJECTS ||--o{ PROJECT_FILES : contains
    PROJECTS {
        bigint id PK
        varchar name
        bool is_public
        timestamp updated_at "indexed"
        timestamp deleted_at "soft delete, indexed"
    }
    PROJECT_MEMBERS {
        bigint project_id PK
        bigint user_id PK
        enum project_role
        timestamp invited_at
        timestamp accepted_at
    }
    PROJECT_FILES {
        bigint id PK
        varchar path
        varchar minio_object_key "projectId/path"
    }
    PROCESSED_EVENTS {
        varchar saga_id PK
        timestamp processed_at
    }

    %% intelligence_db
    CHAT_SESSIONS ||--o{ CHAT_MESSAGES : has
    CHAT_MESSAGES ||--o{ CHAT_EVENTS : "made of"
    CHAT_SESSIONS {
        bigint project_id PK
        bigint user_id PK
    }
    CHAT_MESSAGES {
        bigint id PK
        enum role "USER / ASSISTANT"
        text content
        int tokens_used
    }
    CHAT_EVENTS {
        bigint id PK
        enum type "THOUGHT / MESSAGE / FILE_EDIT / TOOL_LOG"
        int sequence_order
        text content
        varchar file_path
        varchar saga_id
        enum status "PENDING / CONFIRMED / FAILED"
    }
    USAGE_LOGS {
        bigint id PK
        bigint user_id "unique with date"
        date date
        int tokens_used
    }
```

File **contents** are stored in MinIO, not PostgreSQL. The `projects` bucket holds `{projectId}/{path}` objects, and the `starter-projects` bucket holds the template. PostgreSQL keeps only the path and the object key.

---

## API Reference

Paths are shown as each service serves them, including its context path. The gateway's route definitions and public-route list are in the external config repo. 🔒 means `Authorization: Bearer <token>` is required.

### Account Service (`/account`)

| Method | Path | Body | Response |
|---|---|---|---|
| `POST` | `/auth/signup` | `{ username (email), name, password }` | `{ token, user: { id, username, name } }` |
| `POST` | `/auth/login` | `{ username, password }` | `{ token, user }` |
| `GET` 🔒 | `/api/me/subscription` | — | `{ plan, status, currentPeriodEnd, tokensUsedThisCycle }` |
| `POST` 🔒 | `/api/payments/checkout` | `{ planId }` | `{ checkoutUrl }` |
| `POST` 🔒 | `/api/payments/portal` | — | `{ portalUrl }` |
| `POST` | `/webhooks/payment` | Stripe event (raw) | `200` |

### Workspace Service (`/workspace`) 🔒

| Method | Path | Permission | Description |
|---|---|---|---|
| `GET` | `/projects` | member | List my projects, with my role in each |
| `POST` | `/projects` | plan limit | Create a project `{ name }` and copy the starter template into it |
| `GET` | `/projects/{id}` | VIEW | Project summary with my role |
| `PATCH` | `/projects/{id}` | EDIT | Rename |
| `DELETE` | `/projects/{id}` | DELETE | Soft delete |
| `POST` | `/projects/{id}/deploy` | — | Start or resume the live preview → `{ previewUrl }` |
| `GET` | `/projects/{id}/files` | — | File tree `{ files: [{ path }] }` |
| `GET` | `/projects/{id}/files/content?path=src/App.tsx` | — | Raw file contents |
| `GET` | `/projects/{id}/members` | VIEW_MEMBERS | List members |
| `POST` | `/projects/{id}/members` | MANAGE_MEMBERS | Invite `{ username, role }` |
| `PATCH` | `/projects/{id}/members/{userId}` | MANAGE_MEMBERS | Change role `{ role }` |
| `DELETE` | `/projects/{id}/members/{userId}` | MANAGE_MEMBERS | Remove member |

### Intelligence Service (`/intelligence`) 🔒

| Method | Path | Description |
|---|---|---|
| `POST` | `/chat/stream` | `{ message, projectId }` → `text/event-stream` of `{ text }` chunks (needs EDIT) |
| `GET` | `/chat/projects/{projectId}` | Chat history: messages with ordered events (thoughts, messages, file edits, tool logs) |

### Internal endpoints (service to service, over Feign)

| Service | Path |
|---|---|
| account | `GET /internal/v1/users/{id}`, `GET /internal/v1/users/by-email?email=`, `GET /internal/v1/billing/current-plan` |
| workspace | `GET /internal/v1/projects/{id}/files/tree`, `.../files/content?path=`, `.../permissions/check?permission=EDIT` |

### Errors

The common-lib `GlobalExceptionalHandler` (auto-configured) and the gateway both return a single JSON `ApiError` shape. `ResourceNotFoundException` → 404, `BadRequestException` → 400, authentication failures → 401.

---

## Tech Stack

| Area | Technology |
|---|---|
| Language | Java 21 |
| Framework | Spring Boot 4.0, Spring Web MVC, Spring Data JPA, Spring Security, Bean Validation |
| AI | Spring AI 2.0 (`ChatClient`, streaming, `@Tool` calling, custom `StreamAdvisor`), OpenAI-compatible API (OpenAI / OpenRouter) |
| Microservices | Spring Cloud 2025.1: Gateway (WebFlux), Config Server (Git), OpenFeign, Netflix Eureka (local only) |
| Messaging | Apache Kafka (Confluent 7.5, KRaft mode), Spring Kafka |
| Data | PostgreSQL 16 (pgvector image), Redis 7, MinIO (S3-compatible) |
| Payments | Stripe Java SDK: Checkout, Customer Portal, signed webhooks |
| Orchestration | Kubernetes on GKE, Fabric8 Kubernetes Client, NGINX Ingress, NetworkPolicies, RBAC |
| Preview proxy | Node.js 20, `http-proxy`, `ioredis` |
| Build and deploy | Maven, Jib (no Dockerfiles for Java services), GitHub Actions with Workload Identity Federation |
| Code generation | Lombok, MapStruct |

---

## Project Structure

```
distributed-lovable/
├── api-gateway/            # Spring Cloud Gateway, GatewayJwtAuthFilter, CORS
├── account-service/        # Auth, Stripe billing, subscriptions, internal user/plan API
├── workspace-service/      # Projects, members, files (MinIO), saga consumer, K8s deployments
├── intelligence-service/   # Spring AI chat, tools, advisors, parser, usage, saga responses
├── config-service/         # Spring Cloud Config Server (→ lovable-config-server repo)
├── discovery-service/      # Eureka (local dev)
├── common-lib/             # Shared security, DTOs, enums, events, error handling
├── k8s/
│   ├── infra/              # namespaces + ConfigMap, Ingress, NetworkPolicies, runner pool
│   ├── stateful/           # pgvector (Postgres), Kafka, Redis, MinIO StatefulSets
│   ├── services/           # Deployments + Services (+ RBAC for workspace-service)
│   └── proxy/              # Node.js wildcard preview proxy (Dockerfile + manifest)
└── .github/workflows/      # Per-service build → Docker Hub → GKE rollout
```

---

## Running Locally

### Prerequisites

- JDK 21 and Maven (each service has `./mvnw`)
- Docker (for PostgreSQL, Kafka, Redis and MinIO)
- An OpenAI or OpenRouter API key, and Stripe test keys
- Access to the config repo (or your own copy of it). Every business service reads its settings from Spring Cloud Config at `http://localhost:8888`

### 1. Start the infrastructure

```bash
docker run -d --name pg -p 5432:5432 -e POSTGRES_PASSWORD=postgres pgvector/pgvector:pg16
docker run -d --name redis -p 6379:6379 redis:7-alpine
docker run -d --name minio -p 9000:9000 -p 9001:9001 \
  -e MINIO_ROOT_USER=minio -e MINIO_ROOT_PASSWORD=minio123 minio/minio server /data --console-address ":9001"
docker run -d --name kafka -p 9092:9092 confluentinc/confluent-local:7.5.0
```

Then:

- Create the databases `account_db`, `workspace_db` and `intelligence_db`. You can reuse the SQL in `k8s/stateful/pgvector.yaml`.
- In the MinIO console, create the buckets `projects` and `starter-projects`.
- Upload the starter template under `starter-projects/react-vite-tailwind-daisyui-starter/`.

### 2. Build the shared library first

```bash
cd common-lib && ./mvnw clean install -DskipTests
```

### 3. Start the services

```bash
cd config-service    && GITHUB_TOKEN=<token> ./mvnw spring-boot:run   # :8888
cd discovery-service && ./mvnw spring-boot:run                         # :8761
cd account-service   && ./mvnw spring-boot:run                         # :9050
cd workspace-service && ./mvnw spring-boot:run                         # :9020
cd intelligence-service && ./mvnw spring-boot:run                      # :9030
cd api-gateway       && ./mvnw spring-boot:run                         # :8080
```

Preview deployment needs a reachable Kubernetes cluster (Fabric8 reads `~/.kube/config`). Running the runner pool and the proxy in a local **kind** or **minikube** cluster works well.

---

## Deploying to Kubernetes (GKE)

### 1. Create the secret

```bash
kubectl create namespace lovable-core
kubectl -n lovable-core create secret generic app-secrets \
  --from-literal=JWT_SECRET=... \
  --from-literal=POSTGRES_PASSWORD=... \
  --from-literal=ACCOUNT_DB_PASSWORD=... \
  --from-literal=WORKSPACE_DB_PASSWORD=... \
  --from-literal=INTELLIGENCE_DB_PASSWORD=... \
  --from-literal=MINIO_ROOT_USER=... --from-literal=MINIO_ROOT_PASSWORD=... \
  --from-literal=AI_API_KEY=... \
  --from-literal=STRIPE_API_KEY=... --from-literal=STRIPE_WEBHOOK_SECRET=... \
  --from-literal=GIT_USERNAME=... --from-literal=GIT_PASSWORD=...
```

The runner pods' `syncer` containers read the MinIO credentials from an `app-secrets` secret in **`lovable-previews`** too, so create one there with `MINIO_ROOT_USER` and `MINIO_ROOT_PASSWORD`.

### 2. Apply the manifests in this order

```bash
kubectl apply -f k8s/infra/namespaces.yaml          # namespaces + shared ConfigMap
kubectl apply -f k8s/stateful/                      # Postgres, Kafka, Redis, MinIO
kubectl apply -f k8s/services/config-service.yaml   # config must be up first
kubectl apply -f k8s/services/                      # gateway, account, workspace, intelligence, frontend
kubectl apply -f k8s/proxy/proxy-deployment.yaml    # preview proxy
kubectl apply -f k8s/infra/runner-pool.yaml         # warm runner pods
kubectl apply -f k8s/infra/core-network-policies.yaml -f k8s/infra/preview-network-policies.yaml
kubectl apply -f k8s/infra/ingress.yaml             # needs the ingress-nginx controller
```

### 3. DNS

Point `doprogram.xyz`, `www`, `api` and `*.previews` at the NGINX Ingress load balancer IP. The Ingress sets 3600-second read and send timeouts so long SSE chat streams aren't cut off.

Services set CPU and memory requests and limits, plus liveness and readiness probes on `/<context>/actuator/health`. They start with config-client retries (10 attempts, 3-second interval), so the order they come up in doesn't matter.

---

## CI/CD

Each service has its own GitHub Actions workflow, triggered only by changes under that service's folder on `master`:

```mermaid
flowchart LR
    A[push to master<br/>paths: service/**] --> B[Set up JDK 21]
    B --> C[Build common-lib<br/>mvn install]
    C --> D[Jib build + push<br/>anshkapil47/lovable-SERVICE:SHA + latest]
    D --> E[Authenticate to GCP<br/>Workload Identity Federation]
    E --> F[kubectl set image<br/>-n lovable-core]
    F --> G[kubectl rollout status]
```

- **No long-lived GCP keys.** Authentication uses OIDC Workload Identity Federation.
- **Images are tagged with the commit SHA**, so every rollout can be traced back to its commit and rolled back.
- Workflows exist now for `account-service`, `api-gateway` and `config-service`.

---

## Design Decisions

- **Saga instead of a distributed transaction.** File writes cross service boundaries, so they are sent as events with ACKs and idempotent handling instead of synchronous calls. The chat stream never waits on storage.
- **Pre-warmed pool instead of a pod per request.** Starting a pod and running `npm install` from scratch takes minutes. Claiming a warm pod with cached packages brings that down to seconds, and the label-selector trick refills the pool for free.
- **Routes in Redis instead of an Ingress per preview.** Creating Kubernetes objects for every preview is slow and clutters the cluster. One wildcard Ingress plus a Redis lookup sends traffic to the right pod straight away, and the TTL cleans up old routes.
- **Defense in depth.** JWTs are checked at the gateway and again in each service. Project permissions use `@PreAuthorize`. AI-generated code runs in a separate namespace with tightly restricted network access.
- **Shared code as a Spring Boot starter.** `common-lib` registers its security and error handling through `AutoConfiguration.imports`, so every service gets them just by adding the dependency.
- **External config.** Spring Cloud Config, backed by Git, keeps settings and routes for each environment out of the service images.

---

## Known Gaps and Roadmap

- [ ] **Daily token limits are not enforced.** `usageService.checkDailyTokensUsage()` is commented out in `AiGenerationServiceImpl`.
- [ ] **`@PreAuthorize` on `updateProject` and `softDelete` refers to `#projectId`, but the method parameter is named `id`.** The permission check gets `null` and always fails. Rename the parameter or use `#id`.
- [ ] **`inviteMember` reads `InviteMemberRequest` with `@PathVariable`.** It should be `@RequestBody`.
- [ ] **Stripe webhook:** the case `customer.subscription.completed` should be `customer.subscription.updated`. Also, `renewSubscriptionPeriod` never saves the entity (it is not `@Transactional` and has no `save`).
- [ ] **Saga failures are only logged.** Set failed `FILE_EDIT` events to `FAILED` and show the error to the user.
- [ ] `finalizeChats` calls `usage.getPromptTokens()` even when `usage` is null.
- [ ] Add deploy workflows for `workspace-service` and `intelligence-service`.
- [ ] Release preview pods automatically when idle (TTL), and enforce the plan's `maxPreviews`.
- [ ] Use pgvector for semantic code search and retrieval over project files.
- [ ] Add docker-compose for one-command local setup, and Testcontainers integration tests.

---

## Author

**Ansh Kapil** — [GitHub @AnshKapil-47](https://github.com/AnshKapil-47)
