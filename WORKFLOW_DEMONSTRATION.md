# IVP Command Service — Step-by-Step Demo

Use this guide to walk through the assignment example flow. This demonstration simulates the interaction between the **API Service**, **Scheduler**, and **Order Domain** using Kafka messages.

---

## 1. Preparation

Open **4 terminals** to observe the full lifecycle:

| Terminal | Role | Command |
| :--- | :--- | :--- |
| **1** | Infrastructure | `docker compose up -d` |
| **2** | Application | `mvn spring-boot:run -Dspring-boot.run.profiles=local` |
| **3** | Event Watcher | (See Step 2 below) |
| **4** | Commands | (Used to send messages) |

### Start Infrastructure & App
In **Terminal 1**, start the database and Kafka:
```bash
docker compose up -d
```

In **Terminal 2**, start the service:
```bash
mvn spring-boot:run -Dspring-boot.run.profiles=local
```
*Wait until you see: `ivp-command-service: partitions assigned`.*

---

## 2. Observe the Outcome

In **Terminal 3**, run this command to watch all outbound events and commands in real-time. This is where you will see the service's responses.

```bash
kcat -C -b localhost:9092 -t ivp-events -t order-commands -o beginning \
  -f '\nTopic: %t | Key: %k\nPayload: %s\n---\n'
```

---

## 3. Step-by-Step Workflow

Run all commands below in **Terminal 4**.

### Step 1: Create a Plan
Create the "Monthly Tech" plan (AAPL €100 + GOOGL €50).

```bash
COMMAND_ID=$(uuidgen | tr '[:upper:]' '[:lower:]')
USER_ID=$(uuidgen | tr '[:upper:]' '[:lower:]')

printf '{"commandId":"%s","userId":"%s","name":"Monthly Tech","executionDay":15,"investments":[{"instrument":"AAPL","amount":100.00},{"instrument":"GOOGL","amount":50.00}]}' \
  "$COMMAND_ID" "$USER_ID" \
| kcat -P -b localhost:9092 -t ivp-commands -k "$COMMAND_ID" \
  -H "__TypeId__=com.bux.ivp.command.dto.CreatePlanCommand"
```

**Expected Outcome:**
- **Terminal 3 (Watcher):** You will see a `PlanCreated` event on the `ivp-events` topic.
- **Verification:** Run this to see the plan in the database:
  ```bash
  docker exec -it ivp-postgres psql -U ivp_user -d ivp -c "SELECT plan_id, name, status FROM plans;"
  ```
- **Action:** Copy the `plan_id` from the output for the next step.
  ```bash
  PLAN_ID="<paste-plan-id-here>"
  ```

---

### Step 2: Execute the Plan
Trigger the execution for a specific date.

```bash
printf '{"planId":"%s","executionDate":"2026-03-01"}' "$PLAN_ID" \
| kcat -P -b localhost:9092 -t ivp-commands -k "$PLAN_ID" \
  -H "__TypeId__=com.bux.ivp.command.dto.ExecutePlanCommand"
```

**Expected Outcome:**
- **Terminal 3 (Watcher):** You will see two `CreateOrder` commands on the `order-commands` topic (one for AAPL, one for GOOGL).
- **Verification:** Check the pending orders in the database:
  ```bash
  docker exec -it ivp-postgres psql -U ivp_user -d ivp -c "SELECT order_id, instrument, amount, status FROM plan_orders;"
  ```
- **Action:** Copy both `order_id` values from the database output or Terminal 3.
  ```bash
  AAPL_ORDER_ID="<id-for-AAPL>"
  GOOGL_ORDER_ID="<id-for-GOOGL>"
  ```

---

### Step 3: Simulate AAPL Success
Simulate the Order Domain successfully executing the AAPL order.

```bash
printf '{"orderId":"%s","executedAt":"2026-03-01T10:00:00Z"}' "$AAPL_ORDER_ID" \
| kcat -P -b localhost:9092 -t order-events -k "$AAPL_ORDER_ID" \
  -H "__TypeId__=com.bux.ivp.event.dto.OrderExecutedEvent"
```

**Expected Outcome:**
- **Terminal 3 (Watcher):** You will see a `PlanOrderFilled` event.
- **Verification:** AAPL status should now be `FILLED`:
  ```bash
  docker exec -it ivp-postgres psql -U ivp_user -d ivp -c "SELECT instrument, status FROM plan_orders;"
  ```

---

### Step 4: Simulate GOOGL Failure
Simulate the Order Domain rejecting the GOOGL order.

```bash
printf '{"orderId":"%s","failureReason":"insufficient liquidity","failedAt":"2026-03-01T10:01:00Z"}' "$GOOGL_ORDER_ID" \
| kcat -P -b localhost:9092 -t order-events -k "$GOOGL_ORDER_ID" \
  -H "__TypeId__=com.bux.ivp.event.dto.OrderFailedEvent"
```

**Expected Outcome:**
- **Terminal 3 (Watcher):** You will see `PlanOrderRejected` followed by `PlanExecutionCompleted` with `result: PARTIALLY_FILLED`.
- **Verification:** The execution is now complete:
  ```bash
  docker exec -it ivp-postgres psql -U ivp_user -d ivp -c "SELECT execution_date, status FROM plan_executions;"
  ```

---

## 4. Final Database Snapshot

At the end of the demo, you can visualize the full state of the system across all tables using this command:

```bash
docker exec -it ivp-postgres psql -U ivp_user -d ivp -c "
SELECT plan_id, name, status FROM plans;
SELECT plan_id, instrument, amount FROM plan_investments ORDER BY instrument;
SELECT execution_id, plan_id, execution_date, status FROM plan_executions;
SELECT order_id, instrument, status, failure_reason FROM plan_orders ORDER BY instrument;
"
```

---

## 5. Cleanup

To wipe all data and reset for a fresh demo run:

```bash
docker compose down -v
```
*(Then restart from Step 1)*
