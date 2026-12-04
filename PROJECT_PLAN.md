# Lock-Free Order Book & Matching Engine (C++17) — Project Plan & Schedule

> **Note:** This document is a blueprint and critical-thinking guide. It intentionally omits implementation code so you can reason through the trade-offs and write the engine yourself.

---

## 1. Project Name Suggestions

Pick one that feels clean, technical, and grounded in low-latency systems/quant terminology:

- **AegisBook** *(deterministic reliability & speed)*
- **QuarkMatch** *(sub-microsecond, lightweight granularity)*
- **ApexLOB** *(direct, domain-specific: Limit Order Book)*
- **VortexEngine** *(high-throughput pipeline architecture)*
- **TickCore** *(clean, exchange-native feel)*

---

## 2. Core Architectural Insight (Read First)

When building a **"Lock-Free Order Book & Matching Engine"**, a common beginner trap is attempting to put `std::atomic` Compare-And-Swap (CAS) loops directly inside Red-Black Tree rotations or linked-list pointer swaps. In practice, that causes severe **cache-line bouncing (MESI traffic)** across CPU cores and introduces complex memory-reclamation hazards (the **ABA problem**, Hazard Pointers, or Epoch-Based Reclamation).

Instead, production low-latency exchanges and HFT systems (inspired by the **LMAX Disruptor** architecture) achieve lock-free concurrency via the **Single-Writer Principle**:

1. **Inbound Lock-Free Ring Buffer (`SPSC` first, `MPSC` as an extension):**
   Network/gateway or replay threads push raw order commands (`New`, `Cancel`, `Modify`) into a pre-allocated, cache-aligned ring buffer without mutexes.
2. **Single Pinned Matching Thread:**
   One dedicated CPU core polls the inbound ring buffer, **exclusively owns** the Order Book memory (zero locks and zero atomic contention inside the price tree or order queues), and executes matching deterministically.
3. **Outbound Lock-Free Ring Buffer (`SPSC`):**
   The matching thread publishes `ExecutionEvent`s (trades, acknowledgments, rejects, book updates) to downstream consumer threads (audit logger, market data feed, risk monitor).

### Architectural Question to Reason Through
*If you later scale across multiple instruments/symbols on a 16-core machine, how does sharding instruments across independent single-writer matching threads compare to sharing a single concurrent book across threads?*

---

## 3. Recommended Directory Layout

```text
<project-name>/
├── CMakeLists.txt
├── PROJECT_PLAN.md            # This roadmap
├── docs/
│   └── architecture.md        # Your design choices, memory layout diagrams, & benchmark results
├── include/<project>/
│   ├── types.hpp              # Fixed-width domain types, commands, execution events
│   ├── object_pool.hpp        # Pre-allocated slab/arena pool (zero hot-path malloc/new)
│   ├── intrusive_list.hpp     # O(1) intrusive doubly-linked FIFO queue per price level
│   ├── price_index.hpp        # Intrusive Red-Black Tree or Skip List for sorted price levels
│   ├── order_map.hpp          # Pre-allocated open-addressing hash map (OrderId -> Order*)
│   ├── ring_buffer.hpp        # Lock-free SPSC (and optionally MPSC) ring buffer
│   ├── order_book.hpp         # Core LOB state & price-time priority matching logic
│   ├── matching_engine.hpp    # Event loop connecting inbound ring -> OrderBook -> outbound ring
│   └── system_utils.hpp       # CPU core pinning, cpu_relax/pause, high-res timing
├── src/
│   ├── order_book.cpp
│   ├── matching_engine.cpp
│   └── main.cpp               # CLI runner / synthetic order stream replay
├── tests/
│   ├── test_object_pool.cpp   # Pool allocation, exhaustion, and reuse invariants
│   ├── test_order_book.cpp    # Deterministic unit tests for all order types & edge cases
│   ├── test_differential.cpp  # Millions of random events vs. a simple std::map reference book
│   └── test_ring_buffer.cpp   # Multi-threaded SPSC/MPSC stress tests under ThreadSanitizer
└── benchmarks/
    ├── bench_order_book.cpp   # Single-threaded matching latency & throughput
    └── bench_pipeline.cpp     # End-to-end multi-threaded tail latency (p50, p99, p99.9, p99.99)
```

---

## 4. Module-by-Module Breakdown (Files, Functions & Design Trade-Offs)

### A. Domain Types & Cache-Friendly Layout (`types.hpp`)
- **Task:** Define fixed-width, trivially copyable (`std::is_trivially_copyable_v`) structs used throughout the hot path.
- **Key Types:**
  - Scalar aliases: `OrderId` (`uint64_t`), `Price` (`int64_t`), `Quantity` (`uint64_t`), `Timestamp` (`uint64_t`), `ParticipantId` (`uint32_t`).
  - Enums (`uint8_t` underlying type): `Side` (`Buy`, `Sell`), `OrderType` (`Limit`, `Market`), `TimeInForce` (`GTC`, `IOC`, `FOK`), `CommandType` (`New`, `Cancel`, `Modify`), `EventType` (`Accepted`, `Rejected`, `Canceled`, `Modified`, `Trade`).
  - Messages & Nodes: `OrderCommand`, `ExecutionEvent`, `Order`, `PriceLevel`.
- **Critical-Thinking Trade-Offs:**
  1. **Fixed-point integers vs. floating-point (`double`):** Why does `double` break exact price comparisons and hash lookups? Choose an integer tick representation (e.g., integer ticks or fixed $10^{-4}$ / $10^{-8}$ scaling).
  2. **Struct field ordering & padding:** Order fields from largest alignment (`8` bytes) to smallest (`1` byte) to eliminate compiler-inserted padding. Check `sizeof(...)` with `static_assert`—aim to fit `OrderCommand` cleanly inside a single **64-byte cache line**.

---

### B. Pre-Allocated Object Pool (`object_pool.hpp`)
- **Task:** Eliminate `new`, `delete`, `malloc`, and `free` on the hot path to avoid OS page faults, allocator locks, and heap fragmentation.
- **Key Functions / Responsibilities:**
  - `init(capacity)` / Constructor: Allocates one contiguous memory block at startup and chains all slots into an intrusive free list.
  - `allocate()` -> `T*` (or slot index): Pops the next free slot in $O(1)$. Returns `nullptr` / invalid sentinel if exhausted.
  - `deallocate(T*)`: Pushes a freed slot back onto the free list in $O(1)$.
  - `used_count()`, `capacity()`: Telemetry helpers.
- **Critical-Thinking Trade-Offs:**
  1. **32-bit slot indices vs. 64-bit raw pointers:** If all `Order` nodes live in one contiguous array, storing 32-bit array indices (`uint32_t`) instead of 64-bit pointers for `prev`/`next`/tree links cuts memory footprint nearly in half, fitting more orders into L1/L2 cache.
  2. **Exhaustion policy:** Fixed capacity with immediate reject vs. pre-allocated chunk expansion. (Fixed capacity is standard for deterministic HFT systems.)

---

### C. Intrusive FIFO Queue (`intrusive_list.hpp`)
- **Task:** Maintain strict **time priority** for all resting orders at a single price level.
- **Why Intrusive?** `std::list<Order*>` performs a separate heap allocation for every list node. Embedding `prev` and `next` links directly inside `Order` (or via an intrusive hook) gives $O(1)$ operations with zero extra memory.
- **Key Functions / Responsibilities:**
  - `push_back(Order*)`: Appends a new resting order to the tail of the level ($O(1)$).
  - `erase(Order*)`: Unlinks any order directly from its pointer during cancellation or modification without scanning ($O(1)$).
  - `front()` / `pop_front()`: Accesses or removes the oldest resting order during matching ($O(1)$).
  - `empty()`: Checks whether the price level has no remaining orders.
- **Critical-Thinking Trade-Offs:**
  - Compare a **circular sentinel-node list** vs. nullable `head`/`tail` pointers. How does a sentinel node eliminate edge-case `if (head == nullptr)` branches in `push_back` and `erase`?

---

### D. Price Level Index (`price_index.hpp`)
- **Task:** Maintain active `PriceLevel` objects sorted by price (descending for Bids, ascending for Asks) with fast Best Bid/Offer (`BBO`) access.
- **Key Functions / Responsibilities:**
  - `best_level()`: Returns the best Bid or best Ask in $O(1)$ by caching a `best_` pointer/index.
  - `find_level(Price)`: Locates an existing price level without inserting.
  - `find_or_insert(Price)`: Finds the level or acquires a new `PriceLevel` from a pool and inserts it in sorted order.
  - `erase_level(PriceLevel*)`: Unlinks an empty level and returns it to the pool; updates `best_` if the best level was removed.
  - `next_level(PriceLevel*)`: Steps to the next-best price when a large aggressive order sweeps multiple price levels.
- **Critical-Thinking Trade-Offs (Major Quant Signal):**
  - **Option 1 — Intrusive Red-Black Tree:** Guaranteed $O(\log L)$ worst-case insert/delete, zero extra allocations, deterministic latency (no tail spikes from random heights). Slightly trickier rotation & parent-pointer invariants.
  - **Option 2 — Skip List:** Simpler pointer logic than RB-Tree rebalancing, cache-friendly forward traversal, probabilistic $O(\log L)$, requires fixed max-tower height to pool cleanly.
  - **Option 3 — Hybrid Direct-Indexed Ring/Array + Tree:** Direct $O(1)$ array lookup for prices near the BBO, falling back to a tree for deep out-of-range levels.
  - *Recommendation:* Implement an **Intrusive Red-Black Tree** (or **Skip List**) first for general price ranges, and compare/document why you chose it in `docs/architecture.md`.

---

### E. Fast Order Lookup Table (`order_map.hpp`)
- **Task:** Map `OrderId` $\rightarrow$ `Order*` in $O(1)$ so `Cancel` and `Modify` commands find the target order immediately.
- **Key Functions / Responsibilities:**
  - `insert(OrderId, Order*)`
  - `find(OrderId)` -> `Order*`
  - `erase(OrderId)`
  - `size()`, `load_factor()`
- **Critical-Thinking Trade-Offs:**
  1. **Why not `std::unordered_map`?** Standard `unordered_map` uses bucket chaining with one heap allocation per entry and high pointer-chasing overhead.
  2. **Open-Addressing Flat Hash Map:** Pre-allocate a power-of-two array (`mask = capacity - 1`) with linear probing or Robin Hood hashing.
  3. **Tombstones vs. Backward-Shift Deletion:** In an order book, 90%+ of orders may be cancelled. Naive tombstones degrade lookup speed over long sessions unless cleared; **backward-shift deletion** shifts subsequent colliding entries back one slot on `erase`, keeping probes short with zero tombstones.
  4. **Hash function:** Why is `OrderId % capacity` dangerous if IDs have patterns, and why is a fast integer mixer (e.g., SplitMix64 / Fibonacci hashing) better?

---

### F. Core Order Book (`order_book.hpp` & `order_book.cpp`)
- **Task:** Implement deterministic price-time priority matching for a single symbol.
- **Key Functions / Responsibilities:**
  - `submit_order(const OrderCommand&, EventCallback/OutboundSink)`:
    - Routes `Limit` vs. `Market` and `GTC` / `IOC` / `FOK`.
    - Matches aggressively against the opposite side while price crosses and remaining quantity $> 0$.
    - Rests unfilled `Limit + GTC` quantity at the tail of its `PriceLevel` and inserts into `order_map`.
  - `cancel_order(OrderId)`:
    - Finds `Order*` in `order_map`, unlinks from `PriceLevel` intrusive list, decrements level `total_quantity`, removes empty level from `price_index`, removes from `order_map`, deallocates `Order*` back to `object_pool`.
  - `modify_order(OrderId, new_price, new_qty)`:
    - Enforces exchange time-priority semantics (see below).
  - `best_bid()`, `best_ask()`, `volume_at(Side, Price)`, `order_count()`.
- **Critical Edge Cases to Solve:**
  1. **Modify Priority Rules:** Decreasing quantity at the *same* price preserves FIFO queue position; increasing quantity or changing price must behave as cancel + replace (loses time priority).
  2. **Fill-or-Kill (`FOK`) Pre-Check:** Must verify sufficient opposite-side liquidity exists at acceptable prices *before* mutating any resting orders.
  3. **Market Orders:** What happens when the opposite book is empty or partially fills a market order? (Remainder is immediately canceled, never rests on the book.)
  4. **Self-Trade Prevention (STP) *(Bonus)*:** Optionally reject or cancel-newest/cancel-oldest if incoming `ParticipantId == resting.participant_id`.

---

### G. Lock-Free Ring Buffer (`ring_buffer.hpp`)
- **Task:** Decouple producer thread(s) from the matching engine thread and the matching engine from downstream consumers without locks.
- **Key Functions / Responsibilities:**
  - `try_push(const T&)` -> `bool`
  - `try_pop(T&)` -> `bool`
  - Optional: `try_push_batch(...)`, `try_pop_batch(...)` to amortize atomic synchronization.
- **Critical-Thinking Trade-Offs (Key Concurrency Mastery):**
  1. **False Sharing Prevention:** Put `head_` and `tail_` on separate 64-byte cache lines (`alignas(64)`). Verify offsets with `offsetof` / `static_assert`.
  2. **Power-of-Two Capacity:** Enforce `static_assert((Capacity & (Capacity - 1)) == 0)` so wraparound uses bitwise `& (Capacity - 1)` instead of integer division `%`.
  3. **Memory Ordering (`std::memory_order`):**
     - Why does an **SPSC** queue only need `acquire` / `release` (and `relaxed` for reading a thread's *own* index), rather than `seq_cst`?
     - Trace the exact happens-before edge: Producer writes payload $\rightarrow$ `head_.store(next, release)` $\rightarrow$ Consumer reads `head_.load(acquire)` $\rightarrow$ Consumer reads payload.
  4. **Cached Remote Index Optimization:** Keep a thread-local copy of the other thread's index (`cached_tail_` in producer, `cached_head_` in consumer) so you only execute a cross-core atomic `load(acquire)` when the cached view looks full or empty.
  5. **SPSC vs. MPSC:** Start with SPSC. Once solid, optionally add a bounded MPSC ring buffer (e.g., per-slot atomic sequence numbers à la Dmitry Vyukov) if you want multiple gateway producer threads.

---

### H. Matching Engine & System Utilities (`matching_engine.hpp`, `system_utils.hpp`)
- **Task:** Orchestrate the pinned event loop and hardware-level tuning.
- **Key Functions / Responsibilities:**
  - `MatchingEngine::run()` / `stop()`: Busy-wait loop draining `inbound_ring`, invoking `order_book`, and pushing `ExecutionEvent`s to `outbound_ring`.
  - `pin_thread_to_core(int core_id)`: Uses OS thread affinity (`SetThreadAffinityMask` on Windows, `pthread_setaffinity_np` on Linux) so the OS scheduler doesn't migrate the matching thread and flush its L1/L2 cache.
  - `cpu_relax()`: Emits `_mm_pause()` on x86-64 inside spin-wait loops to avoid memory-order pipeline clears and reduce power/SMT contention.
  - `read_tsc()` / `steady_clock_ns()`: High-resolution timestamping for latency histograms.

---

## 5. Libraries, C++17 Primitives & Verification Tooling

### Hot Path (Zero Third-Party Dependencies)
Use **pure C++17** on the matching path:
- `<atomic>` (`std::atomic`, `std::memory_order_*`)
- `<cstdint>`, `<cstddef>` (`uint64_t`, `int64_t`, `size_t`)
- `<new>` (placement `new` if needed, `std::hardware_destructive_interference_size` if supported or `64`)
- `<type_traits>` (`static_assert(std::is_trivially_copyable_v<...>)`)
- `<vector>` / `<array>` (only for pre-allocation at startup, never resizing on the hot path)
- `<immintrin.h>` (`_mm_pause`, `__rdtsc` / `__rdtscp`)

### Build, Testing & Benchmarking Tools
- **CMake:** Configure `Release` (`-O3 -march=native` / `/O2`) alongside `Debug + Sanitizers`.
- **GoogleTest** or **Catch2:** Unit tests and differential fuzzing harness.
- **Google Benchmark:** Repeatable microbenchmarks for single-op matching and pipeline throughput.
- **HdrHistogram** (or a simple log-linear bucket histogram): Accurately computes `p50`, `p90`, `p99`, `p99.9`, and `p99.99` tail latency.
- **Sanitizers & Profilers:**
  - **ASan + UBSan:** Catches out-of-bounds array indexing, use-after-free in pools, and unaligned accesses.
  - **ThreadSanitizer (TSan):** Essential for verifying your lock-free ring buffer has zero data races.
  - **Profiler:** Linux `perf stat` / `perf record` or Windows Performance Analyzer / Intel VTune to inspect L1/L2 cache misses and branch mispredictions.

---

## 6. Step-by-Step Build Schedule

Follow this phased schedule so you never debug matching-logic bugs and lock-free concurrency bugs at the same time. Each phase ends with a concrete **Definition of Done**.

### Phase 1: Project Setup, Domain Types & Reference Baseline *(Days 1–2)*
- **Step 1.1:** Initialize Git repo, `CMakeLists.txt`, folder layout, and wire up GoogleTest/Catch2. Enable strict warnings (`-Wall -Wextra -Wpedantic` or `/W4`).
- **Step 1.2:** Study fixed-point pricing, cache-line sizing (`64` bytes), and struct alignment rules. Design and implement `types.hpp` with `static_assert`s verifying sizes and trivial copyability.
- **Step 1.3:** In `tests/`, build a **simple reference Order Book** using `std::map` + `std::list` + `std::unordered_map`. Keep it dead-simple and readable—it is your "oracle" for correctness.
- **Step 1.4:** Write comprehensive unit tests against the reference book covering:
  - Price-time priority across multiple orders & price levels
  - Partial fills and full fills
  - `Limit` vs. `Market`, `GTC` vs. `IOC` vs. `FOK`
  - `Cancel` (head, middle, tail, nonexistent ID)
  - `Modify` (size down preserves priority; size up / price change loses priority)
- **Definition of Done:** Reference book builds cleanly and 100% of unit tests pass.

### Phase 2: Zero-Allocation Pool & Intrusive FIFO Queue *(Days 3–4)*
- **Step 2.1:** Design and implement `object_pool.hpp` (contiguous storage + intrusive free list, `allocate`, `deallocate`).
- **Step 2.2:** Write `test_object_pool.cpp` testing full-capacity allocation, exhaustion handling, deallocate-all-and-reallocate cycles, and interleaved alloc/free patterns.
- **Step 2.3:** Design and implement `intrusive_list.hpp` (circular sentinel or head/tail doubly-linked list).
- **Step 2.4:** Unit-test `push_back`, `pop_front`, `erase` (first, middle, last, only element), and `empty`.
- **Definition of Done:** Zero heap allocations after construction; all tests pass under ASan + UBSan.

### Phase 3: Price Level Index & Flat Order Map *(Days 5–7)*
- **Step 3.1:** Choose your price index structure (**Intrusive Red-Black Tree** recommended, or **Skip List**) and write down its invariants in `docs/architecture.md` before coding.
- **Step 3.2:** Implement `price_index.hpp` supporting Bid (descending) and Ask (ascending) ordering, $O(1)$ `best_level()` caching, `find_or_insert`, and `erase_level`.
- **Step 3.3:** Write standalone stress tests for `price_index.hpp` (random inserts, deletes, best-level tracking, sorted traversal verification after every mutation).
- **Step 3.4:** Implement `order_map.hpp` using open addressing (linear probing or Robin Hood hashing) with backward-shift deletion and an integer hash mixer.
- **Step 3.5:** Stress-test `order_map.hpp` with heavy insert/erase churn (e.g., 500k inserts + 90% deletes) verifying load factor and lookup correctness.
- **Definition of Done:** Both `price_index.hpp` and `order_map.hpp` pass standalone invariant checks with zero leaks or sanitizer errors.

### Phase 4: Core Order Book & Differential Fuzzing *(Days 8–10)*
- **Step 4.1:** Implement `order_book.hpp` and `order_book.cpp` combining `object_pool`, `intrusive_list`, `price_index`, and `order_map`.
- **Step 4.2:** Run all Phase 1 unit tests against your optimized `OrderBook`.
- **Step 4.3:** Build `test_differential.cpp`: seed a deterministic PRNG (`std::mt19937_64`), generate 1,000,000+ randomized commands (`New`, `Cancel`, `Modify` across `Limit`/`Market`/`IOC`/`FOK`), feed each command to **both** your optimized `OrderBook` and the Phase 1 reference book, and assert identical `ExecutionEvent`s, BBO, and level quantities after every operation.
- **Definition of Done:** 1M+ random differential fuzz events pass with zero discrepancies under ASan + UBSan.

### Phase 5: Lock-Free Ring Buffers & Matching Pipeline *(Days 11–13)*
- **Step 5.1:** Study the C++17 memory model (`relaxed`, `acquire`, `release`, `seq_cst`) and false sharing (`alignas(64)`).
- **Step 5.2:** Implement SPSC `ring_buffer.hpp` with power-of-two capacity, cache-line separated indices, and cached remote indices.
- **Step 5.3:** Write `test_ring_buffer.cpp` spawning dedicated producer & consumer threads passing 10M+ sequentially numbered structs; assert strict FIFO order and zero data corruption. **Run under ThreadSanitizer (TSan).**
- **Step 5.4:** Implement `system_utils.hpp` (thread pinning + `cpu_relax`) and `matching_engine.hpp` / `matching_engine.cpp` connecting inbound ring $\rightarrow$ `OrderBook` $\rightarrow$ outbound ring.
- **Step 5.5:** *(Optional Stretch Goal)* Implement a bounded MPSC ring buffer so multiple gateway producer threads can feed one matching engine thread.
- **Definition of Done:** End-to-end multi-threaded pipeline passes deterministic replay + TSan with zero race warnings.

### Phase 6: Benchmarking, Tail Latency Profiling & Documentation *(Days 14–16)*
- **Step 6.1:** Build `bench_order_book.cpp` measuring single-thread throughput (orders/sec) and per-operation latency (`New` resting, `New` matching, `Cancel`, `Modify`).
- **Step 6.2:** Build `bench_pipeline.cpp` measuring end-to-end latency across threads (`p50`, `p99`, `p99.9`, `p99.99`). Read up on **Coordinated Omission** (using fixed-rate pacing so queue wait time is included in measurements).
- **Step 6.3:** Run A/B experiments and record numbers in `docs/architecture.md`:
  - `std::map` + `std::unordered_map` baseline vs. your pool + intrusive RB-Tree + flat map
  - Unpadded atomics vs. `alignas(64)` + cached remote index in the ring buffer
  - Unpinned threads vs. core-pinned threads
- **Step 6.4:** Polish `README.md` and `docs/architecture.md` with architecture diagrams, build instructions, and verified benchmark tables.
- **Definition of Done:** Reproducible benchmarks, clean build/test instructions, and documented before/after latency gains.

---

## 7. Quick Checklist for Interview & Resume Framing

When presenting this project on your resume or in quant/systems interviews, anchor every claim to **why** a choice was made and **what** you measured:
- **Memory & Cache:** Why pre-allocated pools + 32-bit indices + intrusive lists beat `std::list` / `std::map` on tail latency.
- **Concurrency:** Why the Single-Writer Principle + cache-padded SPSC ring buffers with `acquire`/`release` semantics beat mutexes and fine-grained atomic trees.
- **Correctness Rigor:** Differential fuzz testing against a naive oracle over millions of events + ASan/UBSan/TSan verification.
- **Benchmarking Discipline:** Reporting `p99`/`p99.9` tail latency (not just averages) and accounting for Coordinated Omission.
