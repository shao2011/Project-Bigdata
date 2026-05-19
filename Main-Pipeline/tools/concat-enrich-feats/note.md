Delta does not magically reduce the number of feature updates Spark reads from Kafka.

It helps because you stop pushing every feature update through the expensive transaction-join path.

Current design:

```text
6975 sender feature updates
6838 receiver feature updates
        |
        v
applyInPandasWithState
        |
state update + Python/Pandas work for every update
        |
many slow concat micro-batches
```

With Delta state tables:

```text
6975 sender feature updates
6838 receiver feature updates
        |
        v
foreachBatch compact latest per key
        |
MERGE compacted rows into Delta state table
        |
join only txn rows against current state
        |
write 225 final rows
```

So the feature updates still arrive, but they are handled in a cheaper path.

The latency improvement comes from three things.

**1. Feature Updates Are Compacted Before Join Work**

Suppose one batch has many updates for the same key:

```text
nameOrig=C123
window_end=09:00
window_size=6h
```

Current stateful code processes each update individually.

With Delta/foreachBatch, you first do:

```text
keep latest update per key
```

Then only that latest row is merged into the state table.

So 500 feature updates may become, for example, 120 latest state rows before the expensive part.

**2. Transactions Do Not Flow Through Feature-Only Batches**

Current concat has to keep running stateful Python logic even for batches that contain no transaction rows, only feature updates.

That is what we saw:

```text
txn rows reached 225 early
feature rows kept draining for another ~1-2 minutes
```

With Delta, feature-only batches just update the feature-state table. They do not trigger final transaction output logic unless there are pending txns to process.

That is cheaper than `applyInPandasWithState`.

**3. Spark SQL Joins Are Faster Than Python Stateful UDFs**

Your current bottleneck is here:

[join_window_features_chained.py](/home4/haons/Prj-BigDataIntegrProc/Main-Pipeline/tools/concat-enrich-feats/src/join_window_features_chained.py:746)

```python
.applyInPandasWithState(...)
```

This crosses into Python/Pandas and maintains custom state.

With Delta, the join becomes normal Spark DataFrame work:

```python
txns.join(sender_state, keys, "left").join(receiver_state, keys, "left")
```

That stays mostly in Spark’s JVM execution engine and is easier to parallelize.

Important caveat: Delta helps most if you also change when transactions are emitted.

If you emit transactions immediately, you may still output rows before features arrive.

Better pattern:

```text
Batch N:
  feature updates arrive -> compact -> merge into Delta state
  txn rows arrive -> store in pending_txns

Batch N+1:
  read pending_txns
  join with Delta feature state
  emit completed txns
```

So Delta solves the latency problem by turning thousands of feature update messages into compacted state updates, and by making the final transaction join operate on compact state tables instead of streaming every feature update through Python state. It reduces expensive downstream work, not Kafka input volume itself.