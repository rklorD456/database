# Implementation Guide - Key Algorithms & Design Decisions

## Table of Contents
1. [Write-Ahead Logging (WAL)](#write-ahead-logging)
2. [Leader Election Algorithm](#leader-election)
3. [Quorum-Based Replication](#quorum-replication)
4. [Inverted Index](#inverted-index)
5. [Vector Clocks](#vector-clocks)
6. [Consistent Hashing](#consistent-hashing)

---

## 1. Write-Ahead Logging (WAL)

### Purpose
Ensures 100% durability - no acknowledged write is ever lost, even with sudden crashes.

### Algorithm
```python
def set(key, value):
    # Step 1: Write to WAL (SYNCHRONOUS - always succeeds)
    with lock:
        wal_entry = {"op": "set", "key": key, "value": value}
        with open(WAL_FILE, 'a') as f:
            f.write(json.dumps(wal_entry) + '\n')
            f.flush()
            os.fsync(f.fileno())  # Force to disk
    
    # Step 2: Update in-memory data
    data[key] = value
    
    # Step 3: Update data file (may fail in debug mode)
    save_data_file()
    
    return True  # Acknowledged to client
```

### Recovery Process
```python
def recover_from_wal():
    if not wal_exists():
        return
    
    # Read all WAL entries
    entries = read_wal()
    
    # Replay each operation
    for entry in entries:
        if entry["op"] == "set":
            data[entry["key"]] = entry["value"]
        elif entry["op"] == "delete":
            data.pop(entry["key"], None)
        elif entry["op"] == "bulk_set":
            for key, val in entry["items"]:
                data[key] = val
    
    # Checkpoint: save data and clear WAL
    save_data_file()
    clear_wal()
```

### Why It Works
- **Atomicity**: Each WAL entry is one line (atomic write)
- **Durability**: fsync() ensures data reaches disk
- **Recovery**: WAL replay rebuilds exact state
- **Performance**: Async data file writes (WAL is enough)

---

## 2. Leader Election Algorithm

### Purpose
Automatically elect a primary node when cluster starts or primary fails.

### Algorithm (Raft-inspired)
```python
class Node:
    def __init__(self):
        self.term = 0  # Election term
        self.voted_for = None
        self.is_primary = False
        self.last_heartbeat = time.time()
        self.election_timeout = random.uniform(3.0, 6.0)
    
    def election_timer(self):
        while running:
            if is_primary:
                continue
            
            # Check for heartbeat timeout
            if time.time() - last_heartbeat > election_timeout:
                start_election()
    
    def start_election(self):
        # Increment term and vote for self
        term += 1
        voted_for = self.node_id
        votes = 1
        
        # Request votes from peers
        for peer in peers:
            response = peer.request_vote(node_id, term)
            if response.vote_granted:
                votes += 1
        
        # Check if won (majority)
        if votes > len(peers) // 2:
            become_primary()
    
    def become_primary(self):
        is_primary = True
        start_sending_heartbeats()
    
    def send_heartbeat(self):
        while is_primary:
            for peer in peers:
                peer.send_heartbeat(node_id, term)
            time.sleep(1.0)
    
    def receive_heartbeat(self, leader_id, leader_term):
        if leader_term >= self.term:
            self.term = leader_term
            self.is_primary = False
            self.primary_id = leader_id
            self.last_heartbeat = time.time()
```

### Key Properties
- **Safety**: At most one leader per term
- **Liveness**: Eventually elects a leader
- **Randomized timeout**: Prevents split votes

---

## 3. Quorum-Based Replication

### Purpose
Achieve consistency without single primary (Dynamo-style).

### Quorum Rules
```
N = Total replicas
R = Read quorum
W = Write quorum

Consistency: R + W > N

Example: N=3, R=2, W=2
  - Write to 2 nodes
  - Read from 2 nodes
  - Guaranteed to see latest write
```

### Write Algorithm
```python
def quorum_write(key, value):
    # Increment vector clock
    vector_clock.increment()
    
    # Determine replica nodes (consistent hashing)
    replicas = get_replica_nodes(key, N)
    
    # Write to replicas in parallel
    success_count = 0
    for replica in replicas:
        if replica.write(key, value, vector_clock):
            success_count += 1
        
        if success_count >= W:
            return True  # Quorum achieved
    
    return False  # Quorum not met
```

### Read Algorithm
```python
def quorum_read(key):
    # Get replica nodes
    replicas = get_replica_nodes(key, N)
    
    # Read from replicas
    versions = []
    for replica in replicas:
        version = replica.read(key)
        if version:
            versions.append(version)
        
        if len(versions) >= R:
            break  # Quorum achieved
    
    # Resolve conflicts (vector clocks)
    return resolve_conflicts(versions)
```

### Conflict Resolution
```python
def resolve_conflicts(versions):
    if not versions:
        return None
    
    # Find causally latest version(s)
    latest = versions[0]
    for v in versions[1:]:
        if v.vector_clock.happens_after(latest.vector_clock):
            latest = v
        elif latest.vector_clock.happens_after(v.vector_clock):
            continue
        else:
            # Concurrent writes - use tiebreaker
            if sum(v.vector_clock) > sum(latest.vector_clock):
                latest = v
    
    return latest.value
```

---

## 4. Inverted Index

### Purpose
Enable fast full-text search on values.

### Data Structure
```python
inverted_index = {
    "quick": {"doc1", "doc5"},
    "brown": {"doc1", "doc2"},
    "fox": {"doc1", "doc2", "doc6"},
    "python": {"doc3", "doc4"},
    ...
}

key_to_words = {
    "doc1": {"quick", "brown", "fox", ...},
    "doc2": {"brown", "fox", ...},
    ...
}
```

### Indexing Algorithm
```python
def add_document(key, value):
    # Remove old words
    if key in key_to_words:
        for word in key_to_words[key]:
            inverted_index[word].remove(key)
    
    # Tokenize and add new words
    words = tokenize(value)  # lowercase, split
    for word in words:
        inverted_index[word].add(key)
        key_to_words[key].add(word)
```

### Search Algorithm (AND)
```python
def search_and(query):
    words = tokenize(query)
    
    # Start with documents containing first word
    result = inverted_index[words[0]].copy()
    
    # Intersect with other words
    for word in words[1:]:
        result &= inverted_index[word]
    
    return result
```

### Search Algorithm (OR)
```python
def search_or(query):
    words = tokenize(query)
    result = set()
    
    # Union all matching documents
    for word in words:
        result |= inverted_index[word]
    
    return result
```

---

## 5. Vector Clocks

### Purpose
Track causality in distributed systems for conflict detection.

### Data Structure
```python
vector_clock = {
    node_0: 5,  # Node 0 has done 5 operations
    node_1: 3,  # Node 1 has done 3 operations
    node_2: 7   # Node 2 has done 7 operations
}
```

### Operations
```python
class VectorClock:
    def increment(self):
        """Increment this node's clock"""
        self.clock[self.node_id] += 1
    
    def update(self, other_clock):
        """Merge with another clock"""
        for node_id in other_clock:
            self.clock[node_id] = max(
                self.clock.get(node_id, 0),
                other_clock[node_id]
            )
        self.increment()
    
    def happens_before(self, other):
        """Check if this clock happens before another"""
        # All entries ≤ other
        for node_id in self.clock:
            if self.clock[node_id] > other.get(node_id, 0):
                return False
        
        # At least one entry < other
        return any(
            self.clock.get(node_id, 0) < other[node_id]
            for node_id in other
        )
```

### Usage Example
```
Node 0 writes:  VC = {0:1}
Node 1 reads:   VC = {0:1, 1:1}  (merge + increment)
Node 1 writes:  VC = {0:1, 1:2}

Node 0 writes (concurrent): VC = {0:2}
Node 1 writes (concurrent): VC = {0:1, 1:2}

Conflict detected! Neither happens-before the other.
```

---

## 6. Consistent Hashing

### Purpose
Distribute keys evenly across nodes in masterless system.

### Algorithm
```python
def get_replica_nodes(key, replication_factor):
    # Hash the key
    key_hash = md5(key).hexdigest()
    key_int = int(key_hash, 16)
    
    # Hash all nodes
    all_nodes = get_all_nodes()
    
    # Calculate distance from key to each node
    def node_distance(node):
        node_hash = md5(f"{node.host}:{node.port}").hexdigest()
        node_int = int(node_hash, 16)
        return abs(node_int - key_int)
    
    # Sort by distance and take top N
    sorted_nodes = sorted(all_nodes, key=node_distance)
    return sorted_nodes[:replication_factor]
```

### Properties
- **Balanced**: Keys distributed evenly
- **Minimal movement**: Adding/removing nodes affects minimal keys
- **Deterministic**: Same key always maps to same nodes

### Example
```
Key "user123" → hash → 0x7A3F...
Nodes:
  Node 0: 0x12AB... (distance: 0x67...)
  Node 1: 0x89CD... (distance: 0x10...)  ← closest
  Node 2: 0x45EF... (distance: 0x34...)  ← second closest

Replica nodes for "user123": [Node 1, Node 2, Node 0]
```

---

## Performance Optimization Tips

### 1. **Batch WAL Writes**
```python
# Bad: Individual fsync per write
for key, val in items:
    write_to_wal(key, val)
    fsync()

# Good: Batch in single entry
write_to_wal_bulk(items)
fsync()  # Only one fsync
```

### 2. **Background Checkpointing**
```python
def background_checkpoint():
    while running:
        time.sleep(30)  # Checkpoint every 30 seconds
        save_data_file()
        clear_wal()
```

### 3. **Connection Pooling**
```python
# Reuse connections to peers
connection_pool = {}

def get_connection(host, port):
    key = (host, port)
    if key not in connection_pool:
        connection_pool[key] = socket.connect(host, port)
    return connection_pool[key]
```

### 4. **Read-Through Cache**
```python
cache = {}

def get(key):
    if key in cache:
        return cache[key]
    
    value = read_from_disk(key)
    cache[key] = value
    return value
```

---

## Testing Strategies

### 1. **Durability Test**
```python
# Write data
client.Set('key', 'value')

# Kill process (SIGKILL)
os.kill(server_pid, signal.SIGKILL)

# Restart
start_server()

# Verify data exists
assert client.Get('key') == 'value'
```

### 2. **Concurrent Operations**
```python
def worker(thread_id):
    for i in range(100):
        key = f'thread_{thread_id}_{i}'
        client.Set(key, f'value_{i}')
        assert client.Get(key) == f'value_{i}'

threads = [Thread(target=worker, args=(i,)) for i in range(10)]
for t in threads:
    t.start()
for t in threads:
    t.join()
```

### 3. **Atomicity Test**
```python
# Bulk write
items = [(f'key_{i}', f'val_{i}') for i in range(100)]
client.BulkSet(items)

# Kill during operation
kill_randomly_during_bulk_set()

# Restart and verify
keys_found = [k for k, _ in items if client.Get(k) is not None]

# Either all keys exist or none (atomicity)
assert len(keys_found) in [0, 100]
```

---

## Common Pitfalls & Solutions

### 1. **Split Brain**
**Problem**: Two nodes think they're primary  
**Solution**: Use term numbers, reject old terms

### 2. **Lost Updates**
**Problem**: Concurrent writes overwrite each other  
**Solution**: Vector clocks + conflict resolution

### 3. **Data Loss on Crash**
**Problem**: Data in memory not persisted  
**Solution**: WAL with fsync before acknowledgment

### 4. **Slow Recovery**
**Problem**: Large WAL takes time to replay  
**Solution**: Periodic checkpointing + WAL truncation

### 5. **Inconsistent Reads**
**Problem**: Read from stale replica  
**Solution**: Quorum reads (R + W > N)

---

## Further Reading

- **Raft Consensus**: https://raft.github.io/
- **Amazon Dynamo**: Dynamo paper
- **Vector Clocks**: Leslie Lamport's papers
- **ACID Properties**: Database textbooks
- **Consistent Hashing**: Karger et al. paper

---

**This implementation guide provides the theoretical foundation for understanding the codebase. Refer to the actual code for complete implementation details!**
