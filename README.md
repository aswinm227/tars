# TARS
### Trading Architecture & Risk Simulator
<p>
  A real-time options paper trading terminal engineered around execution, risk control, and operational discipline.
</p>
---

## The trading terminal

TARS is a real time self-contained paper trading system for NIFTY and SENSEX options live, and is capable of running on FREE AWS/GCLOUD or any other EC2 instances at lighting fast speed.

It connects live market data, order management, automated execution monitoring, position tracking, capital management, and performance reporting into a single browser-based terminal.

Rather than relying on a single monolithic application, TARS uses independent services to handle market feeds, order validation, execution monitoring, and the user interface.

**Its central philosophy: separate market observation, order execution, and risk enforcement into independently managed components.**

---

## At a glance

| Component | Technology |
|---|---|
| Trading instrument | NIFTY/SENSEX Options |
| Live Market Data | Angel One SmartAPI |
| Backend | Python / FastAPI |
| Live Data Handling | WebSocket |
| Execution management | Python |
| Database | SQLite (WAL mode) |
| Frontend | HTML / CSS / JavaScript |
| Operating environment | Linux / macOS |
| Timezone | Asia/Kolkata (IST) |

### Core capabilities

- Live LTP streaming through Angel One WebSocket integration.
- Market and limit order workflows.
- Automated stop-loss and take-profit monitoring.
- Independent order and position monitoring services.
- Capital allocation and daily loss-limit controls.
- Position square-off and order-history management.
- Performance analytics and monthly P&L reports.
- Browser-based trading dashboard.
- Market-hours-aware service scheduling.

---

## System architecture

TARS follows a modular, multi-process architecture.

```mermaid
flowchart TB
    subgraph MARKET["MARKET DATA LAYER"]
        A["Angel One SmartAPI"]
        B["angelonewebsocket.py"]
        A --> B
    end

    subgraph MONITOR["REAL-TIME MONITORING"]
        C["ltp_watcher · py"]
        D["OrderWatcher.py"]
        B -->|"LTP · WebSocket :9000"| C
        C -->|"FILL / SL / TP signals"| D
    end

    subgraph CORE["TRADING CORE"]
        E["main.py · FastAPI :8000"]
        F["ExecutionEngine.py"]
        G[("SQLite · WAL")]
        H["config.json"]
        E <-->|"Orders / Positions"| G
        F <-->|"Order validation"| G
        F <-->|"Capital / Risk"| H
        D <-->|"Order status / Square-off"| G
        D <-->|"Capital updates"| H
    end

    subgraph FRONTEND["PRESENTATION LAYER"]
        I["Trading Dashboard"]
        J["Order Management"]
        K["History & Reports"]
        I <-->|"HTTP / WebSocket"| E
        J <-->|"HTTP"| E
        K <-->|"HTTP"| E
    end
```

### Architectural design

**1. Market data layer**

`angelonewebsocket.py` authenticates with Angel One and streams live price updates to the local monitoring service.

**2. Monitoring layer**

`ltp_watcher`, a compiled C program, continuously monitors configured price conditions. It communicates execution events to the Python order watcher.

**3. Execution layer**

`ExecutionEngine.py` validates new orders against configured capital and daily loss constraints before creating positions.

**4. Application layer**

`main.py` exposes the FastAPI backend, REST endpoints, browser interface, and square-off functionality.

**5. Persistence layer**

SQLite in WAL mode stores order and position information, allowing the independent services to share application state.

**6. Presentation layer**

The browser dashboard provides access to live positions, capital information, order placement, history, and performance reports.

---

## Service architecture

| Service | Implementation | Responsibility | Runtime |
|---|---|---|---|
| Application server | `main.py` | Web interface, REST API, square-off | Always on |
| Market data feed | `angelonewebsocket.py` | Live Angel One LTP stream | Market hours |
| Execution engine | `ExecutionEngine.py` | Order validation and capital management | Market hours |
| Order watcher | `OrderWatcher.py` | Trigger dispatch and square-off | Market hours |
| Price watcher | `ltp_watcher` | Low-overhead SL/TP/LMT monitoring | Market hours |

Services are managed centrally through `run.sh`.

---

## Getting started

### Prerequisites

- Python 3.9 or later.
- Linux or macOS (Windows through WSL).
- Angel One trading account.
- SmartAPI access and TOTP authentication.
- Git and a C compiler.
- Internet connectivity for broker API access.

### 1. Clone the repository

```bash
git clone <your-repository-url>
cd TARS
```

### 2. Initialize the environment

```bash
chmod +x run.sh
./run.sh --setup
```

The setup process creates the Python virtual environment, installs dependencies, and compiles the C monitoring binary.

### 3. Configure login credentials

Create `credentials.py` using the expected configuration format:

```python
API_KEY = "YOUR_API_KEY"
CLIENT_CODE = "YOUR_CLIENT_CODE"
PASSWORD = "YOUR_PASSWORD"

# TOTP secret
otp = pyotp.TOTP("YOUR_TOTP_SECRET").now()
```

Keep this file private. Never commit broker credentials or TOTP secrets to version control.

### 4. Configure capital and risk parameters

Edit `config.json`:

```json
{
  "default_capital": 50000,
  "CAPITAL": 50000,
  "lot_size": 75,
  "sl_gap": 10,
  "daily_loss_limit": 1000,
  "todays_loss": 0,
  "last_reset_date": "2026-01-01"
}
```

| Parameter | Description |
|---|---|
| `default_capital` | Capital baseline restored during the daily reset |
| `CAPITAL` | Current available capital tracked by the application |
| `lot_size` | NIFTY contract lot-size configuration |
| `sl_gap` | Default stop-loss buffer in points |
| `daily_loss_limit` | Maximum configured daily loss threshold |
| `todays_loss` | Accumulated loss for the current trading day |
| `last_reset_date` | Date used by the daily reset mechanism |

**Important:** Verify the current exchange contract specifications and update `lot_size` whenever the applicable contract changes. Do not assume a historical lot size remains valid.

### 5. Launch TARS

```bash
./run.sh
```
Make sure to register TARS as a service on deployment to a server.
Open your browser:

```text
http://localhost:8000
```
Forward the port through apache on server.
---

## Command reference

TARS uses a single launcher to manage its services.

| Command | Function |
|---|---|
| `./run.sh` | Start TARS with market-hours scheduling |
| `./run.sh --setup` | Initialize environment |
| `./run.sh --force` | Force-start all services regardless of time |
| `./run.sh --stop` | Gracefully stop all managed services |
| `./run.sh --status` | Display service running status |

---

## Application interface

TARS provides four primary browser interfaces.

| Page | URL | Purpose |
|---|---|---|
| Dashboard | `/` | Live positions, capital, VIX |
| Order terminal | `/order` | MKT/LMT order placement |
| Order history | `/history` | Historical orders and statuses |
| Performance reports | `/reports` | P&L reports and calendar heatmap |

### Dashboard

The central monitoring interface for active positions and capital state.

### Order terminal

A browser-based interface for submitting market and limit orders.

### Order history

A historical view of order activity and execution status.

### Performance reports

A reporting interface with date-based P&L analysis and monthly performance summaries.

---

## Order lifecycle

The order-management system supports two order workflows: market orders and limit orders.

```mermaid
flowchart TD
    A["User submits order"] --> B["main.py"]
    B --> C{"Order type"}
    C -->|"Market"| D["ExecutionEngine"]
    C -->|"Limit"| E["OrderWatcher / C watcher"]
    D --> F["Capital and risk validation"]
    F --> G["Position creation"]
    E --> H{"Limit price reached?"}
    H -->|"No"| E
    H -->|"Yes"| I["Fill notification"]
    I --> J["Order marked completed"]
    J --> F
    G --> K["Monitor open position"]
    K --> L{"SL or TP triggered?"}
    L -->|"No"| K
    L -->|"Yes"| M["Square-off workflow"]
    M --> N["Update position and capital"]
```

### Market orders

1. The order is submitted through the browser interface.
2. The backend records the order.
3. The execution engine processes it.
4. Capital and risk conditions are checked.
5. The position is created in the database.

### Limit orders

1. The limit order is submitted.
2. The order watcher monitors the configured limit price.
3. A matching price condition generates a fill notification.
4. The order status is updated.
5. The execution engine processes the position.

### Position monitoring

The monitoring process continuously evaluates configured stop-loss and take-profit conditions.

When a trigger is detected, the order watcher initiates the corresponding square-off workflow.

---

## Capital and risk management

Risk management is a core part of TARS.

The system maintains capital information and a configurable daily loss threshold.

### Capital accounting

The configured accounting workflow is:

**Market order**

```text
CAPITAL -= quantity × lot_size × entry_price
```

**Limit order**

```text
CAPITAL -= quantity × lot_size × fill_price
```

**Position closure**

```text
CAPITAL += quantity × lot_size × exit_price
```

**Daily reset**

```text
CAPITAL = default_capital
todays_loss = 0
```

### Daily loss protection

TARS uses `daily_loss_limit` to restrict new order acceptance after the configured loss threshold is reached.

```text
IF todays_loss >= daily_loss_limit:
    DENY_NEW_ORDERS
```

This is an application-level risk control, not a guarantee against losses.

Actual broker execution, partial fills, rejected orders, network failures, slippage, and discrepancies between local and broker state must be accounted for independently.

---

## REST API

TARS exposes the following application endpoints.

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/positions` | Retrieve open positions |
| `POST` | `/place_order` | Submit a new order |
| `POST` | `/squareoff` | Request position square-off |
| `GET` | `/order_history` | Retrieve historical orders |
| `GET` | `/config` | Retrieve current configuration and capital state |
| `GET` | `/vix` | Retrieve current India VIX data |
| `GET` | `/api/reports/range` | Retrieve date-range P&L |
| `GET` | `/api/reports/monthly` | Retrieve monthly P&L summary |

The backend is built with FastAPI, making the application extensible for additional reporting, monitoring, and integrations.

---

## Data persistence

TARS uses SQLite with Write-Ahead Logging (WAL) enabled.

Primary application data is maintained in:

```text
TARSDatabase.db
```

The database is shared by the independent Python services.

### Supporting configuration and data files

| File | Purpose |
|---|---|
| `config.json` | Capital and risk configuration |
| `tokendata.json` | Symbol-to-token mapping |
| `watches.json` | Active SL/TP/LMT watch configuration |
| `vixdata.json` | Latest VIX information |
| `credentials.py` | Broker authentication details |

### Logging

Each service maintains its own log file under `logs/`.

```text
logs/
├── main.log
├── angelonewebsocket.log
├── ExecutionEngine.log
├── OrderWatcher.log
└── scheduler.log
```

---

## Project structure

```text
TARS/
│
├── run.sh
│
├── main.py
├── ExecutionEngine.py
├── OrderWatcher.py
├── angelonewebsocket.py
│
├── ltp_watcher.c
├── ltp_watcher
│
├── credentials.py
├── config.json
├── requirements.txt
│
├── TARSDatabase.db
├── tokendata.json
├── watches.json
├── vixdata.json
│
├── index.html
├── order.html
├── order_history.html
├── report.html
│
└── logs/
    ├── main.log
    ├── angelonewebsocket.log
    ├── ExecutionEngine.log
    ├── OrderWatcher.log
    └── scheduler.log
```

---

## Security and operational considerations

TARS interacts with broker credentials, trading activity, and capital information. Deployment security is essential.

Before exposing the application beyond localhost:

- Keep `credentials.py`, `config.json`, database files, and sensitive logs out of public repositories.
- Use environment-based secrets or an appropriate secret manager for broker credentials.
- Use strong password hashing such as Argon2id or PBKDF2 rather than an unsalted SHA-256 password hash.
- Enforce authentication and authorization on every sensitive API endpoint.
- Use HTTPS and secure session handling.
- Restrict network access to the application and its internal WebSocket services.
- Validate order quantities, prices, and risk limits on the server.
- Implement safeguards against duplicate order submission.
- Reconcile local positions and capital against broker state.
- Test restart recovery and failure handling before live deployment.

The presence of a login page or password configuration alone does not establish that every API endpoint is protected.

---

## Development roadmap

Potential future development areas:

- [ ] Broker-state reconciliation and recovery after service restarts.
- [ ] Stronger authentication and user management.
- [ ] Persistent audit logs and execution-event tracing.
- [ ] Improved duplicate-order and partial-fill handling.
- [ ] Configurable risk profiles and position limits.
- [ ] Historical trade replay and behavioral analytics.
- [ ] Multi-user architecture and isolated user accounts.
- [ ] Performance dashboards and advanced reporting.
- [ ] Deployment monitoring and automated health checks.

---

## Disclaimer

TARS is an independently developed trading software project intended for research, simulation, monitoring, and execution workflows.

It is not investment advice, a recommendation to trade, or a guarantee of profitability.

Options trading involves substantial financial risk. Automated monitoring and application-level risk controls cannot eliminate execution failures, market gaps, broker outages, or losses.

Users are responsible for validating broker integration, exchange specifications, order execution, and regulatory compliance before using the system with real capital.

The software uses free API facility provided by Angel One Limited for its customers and commercialisation of this application may result in legal issues. TARS is a tool to use the API for customised papertrading/live integration purposes.
---

<p align="center">

**TARS**

*Observe the market. Control execution. Measure decisions.*

</p>
