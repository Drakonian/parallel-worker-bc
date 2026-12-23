# Parallel Worker for Business Central

<img src="assets/ParallelWorkerBanner.png" alt="Parallel Worker Banner" width="100%">

An AL library for **parallel processing** in Business Central. Split work into chunks, run them across multiple background sessions via StartSession, and collect results, with built-in error handling, timeout control, and dead session recovery.

## Why?

Business Central AL is single-threaded by design. When you need to process thousands of records, call external APIs for a batch of documents, or run heavy calculations across a large dataset — you wait. Sequentially. One record at a time.

**Parallel Worker** changes that. It splits your work into chunks, runs each chunk in a separate background session via `StartSession`, and collects the results back into a single place.

### When to use it

The library splits work into **chunks across N threads** (e.g., 500 items with 4 threads = 4 chunks of ~125 items). Each chunk processes its items sequentially, the speedup comes from running chunks concurrently.

| Scenario | Why it works | What a chunk does |
|---|---|---|
| Calling external REST APIs (tax calculation, address validation, ERP sync) | Network latency dominates — N threads make N concurrent HTTP call streams | Iterates its ~125 items, calling the API sequentially within the chunk |
| Heavy per-record computation (complex pricing, BOM explosion, cost rollup) | CPU-bound work split across multiple concurrent sessions | Processes its slice of records |
| Data validation across large datasets (dimensions, credit limits, inventory) | Read-heavy, no writes, fully independent | Validates its slice, collects errors into results |
| Sending emails or notifications | I/O-bound (SMTP/HTTP) — parallelizes naturally | Sends its batch of emails |
| Data export/transformation (build JSON/XML for integration) | CPU + I/O, no shared state | Transforms its record range |

### When NOT to use it

| Anti-pattern | Why it fails |
|---|---|
| Posting documents (Sales Orders, Purchase Orders, Journals) | Each posting touches shared ledgers, number series, and running totals — chunks deadlock on the same rows |
| Operations using Number Series with Gaps Allowed = false | BC locks the Number Series Line record to guarantee sequential numbers — concurrent sessions serialize on that lock |
| Updating running totals or aggregate fields | Inherently serial — each update depends on the previous value |
| Small datasets | Session startup overhead exceeds the time saved by parallelism |
| Work where items depend on each other's results | No ordering guarantee across chunks, no cross-chunk communication |

## Quick Start

Scenario: fetch the current exchange rate for each currency in a list by calling an external REST API. Each HTTP call is independent and latency-bound — exactly the kind of workload the library speeds up.

### 1. Implement your worker

A worker reads its slice of work from `Ctx`, does its job, and writes back a `JsonObject` result. Items are distributed by the coordinator; the payload is shared across all chunks.

```al
codeunit 50100 "Exchange Rate Worker" implements "PW IParallel Worker"
{
    procedure Execute(var Ctx: Codeunit "PW Chunk Context")
    var
        Items: JsonArray;
        Token: JsonToken;
        Rates: JsonObject;
        Result: JsonObject;
        BaseCurrency: Text;
        CurrencyCode: Text;
        Rate: Decimal;
    begin
        Items := Ctx.GetItems();                          // currencies assigned to this chunk
        BaseCurrency := Ctx.GetTextInput('BaseCurrency'); // shared payload, same for every chunk

        foreach Token in Items do begin                   // JsonArray is 0-based — prefer foreach over index loops
            CurrencyCode := Token.AsValue().AsText();
            Rate := FetchRateFromApi(BaseCurrency, CurrencyCode); // your HTTP call
            Rates.Add(CurrencyCode, Rate);
        end;

        Result.Add('Rates', Rates);
        Ctx.SetResult(Result);
    end;
}
```

### 2. Register via enum extension

The coordinator resolves worker types through this enum, so your worker must be wired in before it can run.

```al
enumextension 50100 "My Worker Types" extends "PW Worker Type"
{
    value(50100; ExchangeRates)
    {
        Implementation = "PW IParallel Worker" = "Exchange Rate Worker";
    }
}
```

### 3. Run it

`RunAndWaitForList` runs the batch, blocks until it finishes, and collects results — one call for the common case. Batch records are kept for monitoring by default; use the `AutoCleanup` overload or `Cleanup(BatchId)` to delete them.

```al
procedure RefreshExchangeRates()
var
    Coordinator: Codeunit "PW Batch Coordinator";
    Currencies: List of [Text];
    Payload: JsonObject;
    Results: List of [JsonObject];
    Result: JsonObject;
    RatesToken: JsonToken;
    i: Integer;
begin
    Currencies.Add('EUR');
    Currencies.Add('GBP');
    Currencies.Add('JPY');
    // ... add more

    Payload.Add('BaseCurrency', 'USD');

    if Coordinator
        .SetThreads(4)
        .SetBatchTimeout(120)
        .RunAndWaitForList("PW Worker Type"::ExchangeRates, Currencies, Payload, Results)
    then
        for i := 1 to Results.Count() do begin
            Result := Results.Get(i);
            Result.Get('Rates', RatesToken);
            StoreRates(RatesToken.AsObject()); // { "EUR": 0.91, "GBP": 0.78, ... }
        end
    else
        Error('Exchange rate refresh failed.');
end;
```

For partial failures, retry, non-blocking execution, or progress polling, use the granular API — see [Coordinator API Reference](#coordinator-api-reference).

## Architecture

### High-Level Overview

```mermaid
graph TB
    subgraph Consumer
        Code["Your Code"]
    end

    subgraph API["Consumer API"]
        Coordinator["PW Batch Coordinator"]
        Context["PW Chunk Context"]
    end

    subgraph Engine["Execution Engine (× N background sessions)"]
        Dispatcher["PW Task Dispatcher"]
        Runner["PW Worker Runner"]
        Worker["Your Worker (Execute)"]
        Dispatcher --> Runner --> Worker
    end

    subgraph Store["State Store (Database as IPC)"]
        Batch["PW Batch"]
        Chunk["PW Batch Chunk"]
    end

    Code -->|"Configure & RunFor*"| Coordinator
    Coordinator -->|"Create records & StartSession ×N"| Store
    Coordinator -.->|"Poll status / Read results"| Store
    Dispatcher -->|"Read input / Write results"| Chunk
    Dispatcher -->|"Update counters"| Batch
```

The library has three layers:

| Layer | Objects | Role |
|---|---|---|
| **Consumer API** | `PW Batch Coordinator`, `PW Chunk Context` | The objects you interact with. Coordinator to run batches, ChunkContext inside your worker's `Execute`. |
| **Execution Engine** | `PW Task Dispatcher`, `PW Worker Runner` | Internal. Each background session runs the dispatcher, which calls your worker. |
| **State Store** | `PW Batch`, `PW Batch Chunk` | Database tables used as an IPC channel between sessions. |

### Why StartSession?

Business Central offers four ways to run code in the background. Here's why the library uses `StartSession`:

| | StartSession | Page Background Tasks | Task Scheduler | Job Queue |
|---|---|---|---|---|
| Can write to DB | Yes | No (read-only) | Yes | Yes |
| Starts immediately | Yes | Yes | No (queued) | No (scheduled) |
| Survives restart | No | No | Yes | Yes |
| Tied to a page | No | Yes | No | No |
| Concurrent sessions | You control | Max 5 per session | Platform-controlled | Platform-controlled |
| Timeout parameter | Yes (`Duration`) | Yes (max 10 min) | No | No |
| Detect dead sessions | Yes (`IsSessionActive`) | N/A | No | No |

**Page Background Tasks** are read-only and canceled if the user navigates away — unsuitable for a general-purpose library. **Task Scheduler** and **Job Queue** are designed for deferred or recurring work, not real-time parallelism — they may not start for seconds or minutes, and it's hard to control how many run concurrently.

`StartSession` is the only option that fires immediately, supports database writes, allows controlling concurrency, and provides session lifecycle management (`IsSessionActive`, `Duration` timeout). The tradeoff is no restart survival, but parallel batches are short-lived (seconds to minutes) — the monitoring pages handle stuck batches if a restart occurs.

### Execution Flow

```mermaid
sequenceDiagram
    participant C as Your Code
    participant BC as Batch Coordinator
    participant DB as Database
    participant S1 as Session 1
    participant S2 as Session 2
    participant W1 as Worker (chunk 1)
    participant W2 as Worker (chunk 2)

    C->>BC: RunForList(WorkerType, Items)
    BC->>DB: INSERT Batch (Status=Running)
    BC->>DB: INSERT Chunk 1 (Status=Pending)
    BC->>DB: INSERT Chunk 2 (Status=Pending)
    BC->>DB: COMMIT
    BC->>S1: StartSession(Dispatcher, Chunk 1)
    BC->>S2: StartSession(Dispatcher, Chunk 2)
    BC-->>C: return BatchId

    C->>BC: WaitForCompletion(BatchId)

    par Session 1
        S1->>DB: Chunk 1 → Running, COMMIT
        S1->>W1: Execute(ChunkContext)
        W1-->>S1: results
        S1->>DB: Worker changes + results + Chunk 1 → Completed, COMMIT
        S1->>DB: Update Batch counters (UpdLock), COMMIT
    and Session 2
        S2->>DB: Chunk 2 → Running, COMMIT
        S2->>W2: Execute(ChunkContext)
        W2-->>S2: results
        S2->>DB: Worker changes + results + Chunk 2 → Completed, COMMIT
        S2->>DB: Update Batch counters (UpdLock), COMMIT
    end

    BC-->>C: return true (all completed)
    C->>BC: GetResults(BatchId)
    BC->>DB: Read Result Payloads
    BC-->>C: List of [JsonObject]
    C->>BC: Cleanup(BatchId)
    BC->>DB: DELETE Batch + Chunks
```

## Three Ways to Split Work

### RunForRecords — automatic record splitting

Pass a `RecordRef` with filters. The coordinator counts the records, divides them into equal chunks, and passes each chunk the primary keys of its first and last record plus the original filters (from all filter groups). Your worker calls `Ctx.GetRecordRef()` to get a positioned `RecordRef`.

```al
// Worker
procedure Execute(var Ctx: Codeunit "PW Chunk Context")
var
    RecRef: RecordRef;
begin
    Ctx.GetRecordRef(RecRef);       // Opens table, applies filters, positions at the chunk's first record

    repeat
        // Process RecRef...
    until not Ctx.NextRecord(RecRef); // Stops at the chunk's last record
end;

// Caller
RecRef.Open(Database::"G/L Entry");
RecRef.SetFilter("Posting Date", '%1..%2', StartDate, EndDate);
BatchId := Coordinator.SetThreads(4).RunForRecords(WorkerType, RecRef);
```

Loop with `Ctx.NextRecord`, not `RecRef.Next()` with a counter. If another session changes the filtered set while the chunk is processing, a counter can run into the next chunk's records and process them twice; `NextRecord` raises an error instead, and the chunk rolls back. Your worker may change filtered fields of the records it processes, but not the fields the `RecordRef` is sorted by.

Temporary records, `MarkedOnly` and records of another company are rejected with an error, because background sessions cannot see them. Use `RunForList` with the record keys instead.

### RunForList — automatic list splitting

Pass a `List of [Text]`. The coordinator splits it into sub-lists and delivers each as a `$Items` JSON array. Best for scenarios where your work items are identifiers (document numbers, customer codes, URLs).

```al
// Worker
procedure Execute(var Ctx: Codeunit "PW Chunk Context")
var
    Items: JsonArray;
    Token: JsonToken;
begin
    Items := Ctx.GetItems();
    foreach Token in Items do // JsonArray is 0-based — prefer foreach over index loops
        ProcessItem(Token.AsValue().AsText());
end;

// Caller
Items.Add('DOC-001');
Items.Add('DOC-002');
Items.Add('DOC-003');
// ...
BatchId := Coordinator.SetThreads(4).RunForList(WorkerType, Items);
```

### RunForChunks — full manual control

You build each chunk's payload yourself as a `JsonObject`. The coordinator creates one chunk per object, no splitting logic. Use this when you need asymmetric chunks or complex payloads.

```al
// Worker
procedure Execute(var Ctx: Codeunit "PW Chunk Context")
var
    ApiUrl: Text;
    BatchSize: Integer;
begin
    ApiUrl := Ctx.GetTextInput('ApiUrl');
    BatchSize := Ctx.GetIntInput('BatchSize');
    // ...
end;

// Caller
var
    Chunks: List of [JsonObject];
    Chunk: JsonObject;
begin
    Chunk.Add('ApiUrl', 'https://api.example.com/batch1');
    Chunk.Add('BatchSize', 100);
    Chunks.Add(Chunk);

    Clear(Chunk);
    Chunk.Add('ApiUrl', 'https://api.example.com/batch2');
    Chunk.Add('BatchSize', 200);
    Chunks.Add(Chunk);

    BatchId := Coordinator.RunForChunks(WorkerType, Chunks);
end;
```

## Coordinator API Reference

### Configuration (fluent builder)

```al
var
    Coordinator: Codeunit "PW Batch Coordinator";
begin
    BatchId := Coordinator
        .SetThreads(8)           // Background sessions (default: 4, must be >= 1)
        .SetBatchTimeout(60)     // Caller stops waiting after 60s — sessions keep running (default: 0 = wait forever)
        .SetSessionTimeout(30000)// Platform kills any session after 30s — dead sessions auto-detected (default: 0 = server default)
        .SetPollInterval(200)    // Polling interval in ms (default: 500)
        .RunForList(...);
```

All four methods return `this`, so you can chain them.

### Simple API (run + wait + collect in one call)

| Method | Description |
|---|---|
| `RunAndWaitForList(WorkerType, Items, var Results): Boolean` | Split a list, wait, collect results |
| `RunAndWaitForList(WorkerType, Items, Payload, var Results): Boolean` | Same, with additional payload merged into each chunk |
| `RunAndWaitForList(WorkerType, Items, Payload, AutoCleanup, var Results): Boolean` | Same, deletes batch records when done if `AutoCleanup` is true |
| `RunAndWaitForList(WorkerType, Items, Payload, AutoCleanup, var Results, var Errors): Boolean` | Same, also collects error messages from failed chunks |
| `RunAndWaitForRecords(WorkerType, RecRef, var Results): Boolean` | Split records, wait, collect results |
| `RunAndWaitForRecords(WorkerType, RecRef, Payload, var Results): Boolean` | Same, with additional payload merged into each chunk |
| `RunAndWaitForRecords(WorkerType, RecRef, Payload, AutoCleanup, var Results): Boolean` | Same, deletes batch records when done if `AutoCleanup` is true |
| `RunAndWaitForRecords(WorkerType, RecRef, Payload, AutoCleanup, var Results, var Errors): Boolean` | Same, also collects error messages from failed chunks |
| `RunAndWaitForChunks(WorkerType, Chunks, var Results): Boolean` | Run chunks, wait, collect results |
| `RunAndWaitForChunks(WorkerType, Chunks, AutoCleanup, var Results): Boolean` | Same, deletes batch records when done if `AutoCleanup` is true |
| `RunAndWaitForChunks(WorkerType, Chunks, AutoCleanup, var Results, var Errors): Boolean` | Same, also collects error messages from failed chunks |

Returns `true` if all chunks succeeded, `false` on failure, partial failure, or timeout. On partial failure, `Results` still contains the output of the chunks that completed, and the `Errors` overloads collect the failure messages. Batch records are kept for monitoring unless `AutoCleanup` is `true` — use the granular API below if you need retry.

Empty input (empty list, empty record set, no chunks) is a no-op: the method returns `true` with empty `Results`.

### Granular API (for non-blocking, retry, progress polling)

**Execution** — returns a `BatchId` for later use:

| Method | Description |
|---|---|
| `RunForList(WorkerType, Items): Guid` | Split a List of [Text] across threads |
| `RunForList(WorkerType, Items, Payload): Guid` | Same, with additional payload merged into each chunk |
| `RunForRecords(WorkerType, RecRef): Guid` | Split a filtered RecordRef across threads |
| `RunForRecords(WorkerType, RecRef, Payload): Guid` | Same, with additional payload merged into each chunk |
| `RunForChunks(WorkerType, Chunks): Guid` | One chunk per JsonObject, no auto-splitting |

All `RunFor*` methods return a **null GUID** when there is nothing to process (empty list, empty record set, no chunks) — check with `IsNullGuid` before using the granular API. `WaitForCompletion` treats a null GUID as success. Payload keys prefixed with `$` are reserved for the framework and rejected with an error.

**Waiting & Status:**

| Method | Description |
|---|---|
| `WaitForCompletion(BatchId): Boolean` | Block until batch finishes. Returns `true` if all chunks succeeded. Must not be called inside a write transaction — its recovery paths commit internally. |
| `IsFinished(BatchId): Boolean` | Non-blocking check. |
| `Recover(BatchId)` | Fails chunks whose session died and repairs stalled counters, without waiting. Call it before `IsFinished` when polling. Must not be called inside a write transaction. |
| `GetStatus(BatchId): Enum "PW Batch Status"` | Current status: `Running`, `Completed`, `PartialFailure`, `Failed`. |
| `GetCompletedChunks(BatchId): Integer` | Number of successfully completed chunks. |
| `GetTotalChunks(BatchId): Integer` | Total chunks in the batch. |

**Results & Errors:**

| Method | Description |
|---|---|
| `GetResults(BatchId, var Results)` | Collects all `JsonObject` results from completed chunks. |
| `GetErrors(BatchId, var Errors)` | Collects error messages from failed chunks. |
| `GetFailedChunkInputs(BatchId, var FailedInputs)` | Returns original input payloads of failed chunks (for retry). |

**Cleanup:**

| Method | Description |
|---|---|
| `Cleanup(BatchId)` | Deletes the batch and all its chunk records. Safe to call while sessions are still running — their outcomes are simply discarded. |

## Chunk Context API

Inside your worker's `Execute` method, `ChunkContext` is your interface to the framework:

### Reading Input

```al
Ctx.GetInput(): JsonObject                  // Full input payload
Ctx.GetTextInput('MyKey'): Text             // Read a text value
Ctx.GetIntInput('MyKey'): Integer           // Read an integer
Ctx.GetDecimalInput('MyKey'): Decimal       // Read a decimal
Ctx.GetBoolInput('MyKey'): Boolean          // Read a boolean
Ctx.GetInputArray('MyKey'): JsonArray       // Read a JSON array
Ctx.GetChunkIndex(): Integer                // This chunk's index (1-based)
Ctx.GetBatchId(): Guid                      // Parent batch ID
```

### List Chunks (RunForList only)

```al
Ctx.HasItems(): Boolean                     // True if chunk contains a $Items array
Ctx.GetItems(): JsonArray                   // The items array assigned to this chunk
```

### Record Chunks (RunForRecords only)

```al
Ctx.IsRecordChunk(): Boolean                // True if chunk contains record-based input
Ctx.GetRecordRef(var RecRef)                // Opens table, applies filter, positions cursor
Ctx.NextRecord(var RecRef): Boolean         // Next record of this chunk; false when done, error if the range changed
Ctx.GetChunkSize(): Integer                  // Number of records in this chunk
```

### Writing Output

```al
Ctx.SetResult(Result: JsonObject)           // Set a single result (replaces previous)
Ctx.AppendResult(Result: JsonObject)        // Append a result (for multi-row output)
```

## How It Works Internally

### Database as IPC

Background sessions in Business Central are completely isolated — no shared memory, no message passing. The only way for sessions to communicate is through the database. Parallel Worker uses two tables as its IPC channel:

- **PW Batch** — one row per batch. Tracks overall status, chunk counters, and completion timestamp. Kept small (no BLOBs) so polling is fast.
- **PW Batch Chunk** — one row per chunk. Carries input/output payloads as BLOBs, plus error information. Linked to its parent batch via `Batch Id`.

### Transaction Safety

The library enforces strict transaction boundaries:

1. **No write transactions allowed at call site.** Before any `RunFor*` method, the coordinator checks `Database.IsInWriteTransaction()`. If you have uncommitted changes, it errors immediately — because the coordinator must `Commit()` internally (to persist chunk records before `StartSession`), and that would silently commit your pending changes.

2. **Workers cannot call Commit().** The dispatcher wraps your `Execute` call with `[CommitBehavior(CommitBehavior::Error)]`. If your worker tries to commit, a runtime error is raised and the chunk is marked as Failed. The platform does not apply this to `if Codeunit.Run(...)`: when its return value is used, it commits on success, and that work survives even if the chunk fails later.

3. **Every Commit is documented.** Every `Commit()` call has an inline comment explaining why it exists:
   - Coordinator: 2 per `RunFor*` call (persist batch + chunks before `StartSession`; persist chunk session ids after all sessions are started). If any `StartSession` call fails, one more commit recounts batch counters with `UpdLock`. During `WaitForCompletion`, dead-session recovery and stalled-counter reconciliation commit when they repair state — which is why `WaitForCompletion` also refuses to run inside a write transaction.
   - Dispatcher: up to 3 per chunk at runtime (persist Running status, persist Failed status, release UpdLock after counter update). The Completed status is saved in the same transaction as the worker's own changes, committed by `Codeunit.Run`
   - `RunAndWait*` with `AutoCleanup`: 1 after the batch records are deleted

```mermaid
flowchart TD
    subgraph coordinator["Coordinator — caller session"]
        direction TB
        A1["RunFor*(WorkerType, Items)"] --> A2{"Write transaction\nactive?"}
        A2 -->|"Yes"| A3["Error: caller has uncommitted\nchanges that would be\nsilently committed"]
        A2 -->|"No"| A4["INSERT Batch + Chunks"]
        A4 --> A5["COMMIT 1\nPersist records — StartSession\nfires immediately, sessions must\nfind chunk records on startup"]
        A5 --> A6["StartSession × N"]
        A6 --> A7["COMMIT 2\nPersist chunk session ids —\ndead-session recovery needs them\nfor chunks that never reach Running"]
    end

    subgraph dispatcher["Dispatcher — background session, per chunk"]
        direction TB
        B1["Claim chunk (UpdLock)\nonly if still Pending\nMark chunk → Running"] --> B2["COMMIT 3\nRunning status visible to caller\npolling with ReadUncommitted"]
        B2 --> B3["Codeunit.Run WorkerRunner\nCommitBehavior::Error applied:\nworker Commit() → runtime error"]
        B3 -->|"Success"| B4["Save results, mark Completed\nin the worker's transaction"]
        B3 -->|"Error"| B5["Codeunit.Run rolls back all\nworker DB changes \nRe-read chunk, capture error\nMark Failed"]
        B4 --> B6["COMMIT 4\n(implicit on success)\nPersist chunk outcome\nbefore taking batch lock"]
        B5 --> B6
        B6 --> B7["UpdLock on Batch row\nRecount chunk statuses\nSet terminal status if all done"]
        B7 --> B8["COMMIT 5\nRelease lock, next dispatcher\nwaiting on UpdLock can proceed"]
    end

    A6 -.->|"starts"| B1

    style A3 fill:#FEF2F2,stroke:#EF4444
    style A5 fill:#DBEAFE,stroke:#3B82F6
    style A7 fill:#DBEAFE,stroke:#3B82F6
    style B2 fill:#DBEAFE,stroke:#3B82F6
    style B6 fill:#DBEAFE,stroke:#3B82F6
    style B8 fill:#DBEAFE,stroke:#3B82F6
```

### Error Handling

```mermaid
flowchart TD
    Start["Dispatcher: OnRun"] --> Claim["Mark chunk as Running<br/>COMMIT"]
    Claim --> Try["Codeunit.Run(Worker Runner)<br/>(CommitBehavior::Error)"]
    Try -->|Success| Save["Save results<br/>Mark Completed<br/>COMMIT"]
    Try -->|Failure| Capture["Capture error text + call stack<br/>Re-read chunk (Codeunit.Run rolled back)<br/>Mark Failed<br/>COMMIT"]
    Save --> Update["UpdateBatchCounters<br/>(UpdLock → recount → COMMIT)"]
    Capture --> Update
    Update --> Done["Session ends"]
```

- `Codeunit.Run` catches any error from your worker, including runtime errors.
- On failure, `Codeunit.Run` rolls back all database changes made during `Execute`, except work the worker committed itself through `if Codeunit.Run(...)`. The dispatcher re-reads the chunk record and stores the error message (up to 2048 chars) and full call stack (as BLOB).
- `UpdateBatchCounters` uses `UpdLock` (`ReadIsolation::UpdLock`) to serialize concurrent counter updates. When all chunks are done, it transitions the batch to `Completed`, `Failed`, or `PartialFailure`. The same UpdLock + recount pattern is used by `StartBatch` when any `StartSession` call fails, ensuring correct counters even if dispatchers finish concurrently.

### Polling

`WaitForCompletion` uses `ReadIsolation::ReadUncommitted` when reading the batch status. This prevents the polling loop from being blocked by the dispatcher's `UpdLock` in `UpdateBatchCounters`. Slightly stale data is acceptable because we retry every `PollInterval` milliseconds.

### Dead Session Recovery

A background session can die without running the dispatcher's error handling: the platform kills it when `SetSessionTimeout` (or the server's default timeout) expires, or an administrator cancels it. Its chunk is then stuck in `Running`.

`WaitForCompletion` checks for this every couple of seconds using `Session.IsSessionActive`, or the `Active Session` table for sessions on another server instance (for example, after a restart); `Recover(BatchId)` does the same check once, for callers that poll. Dead chunks are marked `Failed` with a "Session terminated" error message, and batch counters are recounted using the same UpdLock pattern as `UpdateBatchCounters`, so the batch reaches a terminal status (`Failed` or `PartialFailure`).

Two cases need `SetSessionTimeout`, because an inactive session alone proves nothing:

- **`Pending` chunks.** The session may still be waiting in the server's queue. They are checked once the timeout plus a short margin has passed since the batch was created.
- **Crashed servers.** A server that crashes may leave its sessions listed in `Active Session`. Their chunks are considered dead once the timeout plus one minute has passed.

### Stalled Counter Reconciliation

Independently of session timeouts, `WaitForCompletion` also repairs a rarer failure: a dispatcher that dies *between* committing its chunk's terminal status and updating the batch counters (for example, a lock timeout on the batch row). If every chunk has reached a committed terminal status while the batch row still says `Running` for two consecutive polls, the counters are recounted under `UpdLock` and the batch is moved to its terminal status — so the polling loop can never hang on a batch whose work is actually done.

### Timeout Behavior

`SetBatchTimeout` and `SetSessionTimeout` are independent and serve different purposes:

```mermaid
sequenceDiagram
    participant C as Caller (WaitForCompletion)
    participant S1 as Session 1 (fast worker)
    participant S2 as Session 2 (hung worker)

    Note over C: SetBatchTimeout(5s), SetSessionTimeout(3s)

    C->>S1: StartSession
    C->>S2: StartSession
    C->>C: Poll batch status...

    S1->>S1: Execute (finishes in 1s)
    S1-->>C: Chunk 1 → Completed

    Note over S2: Worker is hung (infinite loop)

    Note over S2: 3s: Platform kills session (SessionTimeout)
    Note over C: 5s: BatchTimeout → still polling

    C->>C: SessionTimeout + margin elapsed
    C->>C: IsSessionActive(S2) → false
    C->>C: Mark chunk 2 Failed
    C->>C: RecountBatchCounters → PartialFailure
    C-->>C: return false
```

| Timeout | Scope | What happens on expiry | Status updated? |
|---|---|---|---|
| `SetBatchTimeout` | Caller session | `WaitForCompletion` returns `false` | No — sessions keep running |
| `SetSessionTimeout` | Each background session | Platform kills the session | Yes — `WaitForCompletion` detects via `IsSessionActive` and marks chunk `Failed` |

### Concurrency & Locking

Multiple dispatchers finish concurrently and update the same batch row. `UpdLock` serializes these updates:

```mermaid
sequenceDiagram
    participant S1 as Dispatcher 1
    participant DB as PW Batch row
    participant S2 as Dispatcher 2

    Note over S1,S2: Both chunks finish at nearly the same time

    S1->>DB: Chunk 1 → Completed, COMMIT
    S2->>DB: Chunk 2 → Completed, COMMIT

    S1->>DB: UpdLock on Batch (acquires U lock)
    S2->>DB: UpdLock on Batch (BLOCKED — waits)

    S1->>DB: Count chunks: Completed=1, Failed=0
    Note over S1,DB: 1+0 ≠ 2 → status stays Running
    S1->>DB: Modify(Completed=1), COMMIT (releases lock)

    Note over S2: Unblocked — acquires U lock
    S2->>DB: Count chunks: Completed=2, Failed=0
    Note over S2,DB: 2+0 = 2 = Total → Completed!
    S2->>DB: Modify(Completed=2, Status=Completed), COMMIT
```

The last dispatcher to acquire the lock always has the most up-to-date count. This same UpdLock + recount pattern is used in three places:

1. **`UpdateBatchCounters`** (dispatcher) — after each chunk finishes
2. **`StartBatch`** (coordinator) — when `StartSession` fails for some chunks
3. **`RecoverDeadSessions`** (coordinator) — when `IsSessionActive` detects killed sessions

## Error Handling & Recovery

### Handling partial failures

```al
BatchId := Coordinator.SetThreads(4).RunForList(WorkerType, Items);

if not Coordinator.WaitForCompletion(BatchId) then begin
    case Coordinator.GetStatus(BatchId) of
        "PW Batch Status"::PartialFailure:
            begin
                // Some chunks succeeded, some failed
                Coordinator.GetResults(BatchId, Results);    // Partial results
                Coordinator.GetErrors(BatchId, Errors);      // Error messages

                // Retry failed chunks
                Coordinator.GetFailedChunkInputs(BatchId, FailedInputs);
                // Re-submit FailedInputs via RunForChunks...
            end;
        "PW Batch Status"::Failed:
            begin
                // All chunks failed
                Coordinator.GetErrors(BatchId, Errors);
                // Log or display errors...
            end;
    end;
end;

Coordinator.Cleanup(BatchId);
```

### Retry pattern

```al
procedure RunWithRetry(WorkerType: Enum "PW Worker Type"; Items: List of [Text]; MaxRetries: Integer)
var
    Coordinator: Codeunit "PW Batch Coordinator";
    FailedInputs: List of [JsonObject];
    Chunks: List of [JsonObject];
    BatchId: Guid;
    Attempt: Integer;
begin
    // First run: use RunForList
    BatchId := Coordinator.SetThreads(4).RunForList(WorkerType, Items);
    Coordinator.WaitForCompletion(BatchId);

    for Attempt := 1 to MaxRetries do begin
        if Coordinator.GetStatus(BatchId) = "PW Batch Status"::Completed then
            break;

        // Collect failed chunk inputs and retry them
        Coordinator.GetFailedChunkInputs(BatchId, FailedInputs);
        Coordinator.Cleanup(BatchId);
        Commit(); // Cleanup leaves a write transaction open — RunFor* refuses to start inside one

        // Retry: use RunForChunks with the original payloads
        Clear(Chunks);
        Chunks := FailedInputs;
        BatchId := Coordinator.RunForChunks(WorkerType, Chunks);
        Coordinator.WaitForCompletion(BatchId);
    end;

    Coordinator.Cleanup(BatchId);
end;
```

A record chunk keeps the boundaries it was created with. If it failed with "record range no longer matches the data", retrying its payload usually fails again — call `RunForRecords` again to build new ranges.

## Non-Blocking Pattern

For long-running batches, avoid blocking the user's session:

```al
// Start the batch and store the BatchId (e.g., on a record or in a page variable)
BatchId := Coordinator.SetThreads(8).RunForRecords(WorkerType, RecRef);
// Don't call WaitForCompletion — return immediately

// Later (e.g., on a timer, or when user clicks "Refresh"):
Coordinator.Recover(BatchId); // Without this, a batch whose session died stays Running
if Coordinator.IsFinished(BatchId) then begin
    if Coordinator.GetStatus(BatchId) = "PW Batch Status"::Completed then
        Coordinator.GetResults(BatchId, Results);
    Coordinator.Cleanup(BatchId);
end;

// Or show progress:
Message('Progress: %1 / %2 chunks completed',
    Coordinator.GetCompletedChunks(BatchId),
    Coordinator.GetTotalChunks(BatchId));
```

## Monitoring

The library ships with two pages for observing batch execution:

- **PW Batches** (page 99000) — list of all batches with status, chunk counters, and timestamps. Actions: View Chunks, Cleanup Selected, Cleanup Older Than 24h.

![PW Batches](assets/BatchesMonitoring.png)

- **PW Batch Chunk List** (page 99001) — chunk details for a batch. Actions: View Full Error, View Error Call Stack, View Input Payload, View Result Payload.

![PW Batch Chunks](assets/BatchChunksMonitoring.png)

### Automatic Cleanup

`PW Batch Cleanup` (codeunit 99003) can be scheduled as a **Job Queue Entry**. By default, its `OnRun` trigger deletes all finished batches older than 24 hours. You can also call `CleanupOlderThan(Hours)` directly.

Only batches in a terminal status are deleted. `OnRun` first calls `Recover` on `Running` batches older than 24 hours, so batches abandoned after a server restart become `Failed` or `PartialFailure` and are deleted by a later run. `CleanupOlderThan` does not do this. Batches that recovery cannot judge (see [Dead Session Recovery](#dead-session-recovery)) stay `Running` — clean those up from the **PW Batches** page.

## Worker Guidelines

### Do

- Keep workers **idempotent** — safe to retry on failure, especially if they call external services or use `if Codeunit.Run(...)`, whose effects are not rolled back
- Operate on **non-overlapping data** — each chunk should be independent
- Use `Ctx.SetResult()` or `Ctx.AppendResult()` to return data
- Handle your own HTTP client setup, record locks, etc. inside `Execute`

### Don't

- **Don't call `Commit()`** — the framework enforces this with `CommitBehavior::Error`
- **Don't rely on execution order** — chunks run in parallel with no ordering guarantee
- **Don't share state between chunks** — each runs in a separate session
- **Don't modify records that other chunks might also modify** — no cross-chunk coordination exists

## Object Map

| Type | ID | Name | Access |
|---|---|---|---|
| Table | 99000 | PW Batch | Public |
| Table | 99001 | PW Batch Chunk | Public |
| Enum | 99000 | PW Batch Status | Public |
| Enum | 99001 | PW Chunk Status | Public |
| Enum | 99002 | PW Worker Type | Public (extensible) |
| Interface | — | PW IParallel Worker | Public |
| Codeunit | 99000 | PW Batch Coordinator | Public |
| Codeunit | 99001 | PW Chunk Context | Public |
| Codeunit | 99002 | PW Task Dispatcher | Internal |
| Codeunit | 99003 | PW Batch Cleanup | Public |
| Codeunit | 99004 | PW Worker Runner | Internal |
| Page | 99000 | PW Batches | Public |
| Page | 99001 | PW Batch Chunk List | Public |
| PermissionSet | 99000 | PW Parallel Worker | Assignable |
| Codeunit | 99100 | PW Sample Worker | Internal (sample) |
| Codeunit | 99101 | PW Sample Record Counter | Internal (sample) |
| Codeunit | 99102 | PW Sample Runner | Internal (sample) |
| Codeunit | 99103 | PW Sample Table Counter | Internal (sample) |
| Page | 99100 | PW Demo | Sample |
| EnumExt | 99100 | PW Sample Worker Type | Sample |

## Known Constraints

1. **No restart survival.** Background sessions created via `StartSession` don't survive server restarts. If the service restarts mid-batch, unfinished chunks are not resumed. `WaitForCompletion`, `Recover` or the scheduled cleanup job marks them `Failed`; chunks that were still queued need `SetSessionTimeout` for this.

2. **No cancellation.** Once a batch is started, there's no way to cancel running chunks. You can wait for them to finish, let `SetBatchTimeout` stop polling, or use `SetSessionTimeout` to have the platform kill sessions that exceed a time limit. Calling `Cleanup` on a live batch is safe, but the running chunks' outcomes are discarded.

3. **No cross-chunk communication.** Each chunk is fully isolated. If you need map-reduce style aggregation, do the "reduce" step in your caller after `GetResults`.

4. **Session limits.** Business Central has per-tenant limits on concurrent background sessions. Don't set thread count too high — 4-8 is typically sufficient.

5. **Commit required before RunFor\*.** The coordinator must commit internally. You cannot have pending write transactions when calling any `RunFor*` method — nor when calling `WaitForCompletion`, whose recovery paths also commit.

6. **Stable record sets for RunForRecords.** Each chunk is tied to the first and last record it had at batch creation, so changes elsewhere in the table do not shift it. If records inside its own range are added, removed or stop matching the filter before the chunk starts, it fails with a "record range no longer matches the data" error. Changes made while a chunk is processing are detected by `Ctx.NextRecord`, but not if the worker loops with `RecRef.Next()`. One record leaving and another entering the same range can cancel out and go unnoticed. Record chunks created by an earlier version of the library cannot be run or retried after an upgrade.

7. **Reserved payload keys.** Payload keys prefixed with `$` (`$Items`, `$TableNo`, `$FilterView`, `$StartIndex`, `$EndIndex`, `$StartPosition`, `$EndPosition`, `$FilterGroup`, `$FilterGroupViews`, `$IsRecordChunk`) are reserved for the framework. `RunForList` and `RunForRecords` reject payloads containing them.

8. **Batch timeout defaults to waiting forever.** With `SetBatchTimeout` unset (0), `WaitForCompletion` polls until the batch reaches a terminal status. A dead `Running` session is recovered automatically, but a session that dies while still queued is not unless `SetSessionTimeout` is set. As defense in depth, set explicit batch and session timeouts in unattended code.