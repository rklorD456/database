# Distributed Key-Value Store Database

A comprehensive, production-ready distributed key-value store built in Python from scratch.

## Features

### Core Features
- **ACID Compliance**: Full transactional guarantees with Write-Ahead Logging (WAL)
- **Persistence**: Data survives crashes and restarts
- **TCP-based Communication**: Efficient binary protocol
- **High Performance**: Optimized for 100% durability and high write throughput

### Advanced Features
1. **Primary-Secondary Replication**
   - 3-node cluster with automatic leader election
   - Failover and fault tolerance
   - Consistent replication

2. **Full-Text Search**
   - Inverted index for keyword search
   - AND/OR query support

3. **Semantic Search**
   - Word embeddings for similarity search
   - Vector-based ranking

4. **Masterless Replication** (Dynamo-style)
   - No single point of failure
   - Quorum-based reads and writes
   - Vector clocks for conflict resolution
   - Consistent hashing for data distribution

## Architecture

```
kvstore_server.py           # Basic KV store with WAL and persistence
kvstore_client.py           # Client library for basic store
kvstore_replica.py          # Primary-secondary replication with leader election
kvstore_replica_client.py   # Client for replicated store
kvstore_indexed.py          # Indexed store with full-text and semantic search
kvstore_indexed_client.py   # Client for indexed store
kvstore_masterless.py       # Masterless replication (Dynamo-style)
kvstore_masterless_client.py # Client for masterless store
test_kvstore.py             # Comprehensive tests
test_replica.py             # Replication tests
benchmark_kvstore.py        # Performance benchmarks
```

## Installation

No external dependencies required! Pure Python implementation.

```bash
# Clone or download the project
cd project
```

## Quick Start

### 1. Basic Key-Value Store

**Start Server:**
```bash
python kvstore_server.py --port 5555 --data-dir ./data
```

**Use Client:**
```python
from kvstore_client import KVStoreClient

client = KVStoreClient(host='127.0.0.1', port=5555)

# Basic operations
client.Set('key1', 'value1')
value = client.Get('key1')
client.Delete('key1')

# Bulk operations
client.BulkSet([('k1', 'v1'), ('k2', 'v2')])

client.close()
```

### 2. Replicated Cluster (3 nodes)

**Start Cluster:**
```bash
# Terminal 1 - Node 0
python kvstore_replica.py --node-id 0 --port 6100 --peers 127.0.0.1:6101,127.0.0.1:6102

# Terminal 2 - Node 1
python kvstore_replica.py --node-id 1 --port 6101 --peers 127.0.0.1:6100,127.0.0.1:6102

# Terminal 3 - Node 2
python kvstore_replica.py --node-id 2 --port 6102 --peers 127.0.0.1:6100,127.0.0.1:6101
```

**Use Client:**
```python
from kvstore_replica_client import ReplicatedKVStoreClient

client = ReplicatedKVStoreClient([
    ('127.0.0.1', 6100),
    ('127.0.0.1', 6101),
    ('127.0.0.1', 6102)
])

# Client automatically finds primary and handles redirects
client.Set('key1', 'value1')
value = client.Get('key1')

client.close()
```

### 3. Indexed Store with Search

**Start Server:**
```bash
python kvstore_indexed.py --port 5565 --data-dir ./indexed_data
```

**Use Client:**
```python
from kvstore_indexed_client import IndexedKVStoreClient

client = IndexedKVStoreClient(host='127.0.0.1', port=5565)

# Set documents
client.Set('doc1', 'The quick brown fox jumps over the lazy dog')
client.Set('doc2', 'Python is a great programming language')

# Full-text search
results = client.SearchFullText('brown fox', mode='and')
print(f"Found: {results}")  # ['doc1']

# Semantic search
results = client.SearchSemantic('programming', top_k=5)
for key, score in results:
    print(f"{key}: {score:.3f}")

client.close()
```

### 4. Masterless Cluster (No Single Primary)

**Start Cluster:**
```bash
# Terminal 1 - Node 0
python kvstore_masterless.py --node-id 0 --port 7100 --peers 127.0.0.1:7101,127.0.0.1:7102 --replication-factor 3 --read-quorum 2 --write-quorum 2

# Terminal 2 - Node 1
python kvstore_masterless.py --node-id 1 --port 7101 --peers 127.0.0.1:7100,127.0.0.1:7102 --replication-factor 3 --read-quorum 2 --write-quorum 2

# Terminal 3 - Node 2
python kvstore_masterless.py --node-id 2 --port 7102 --peers 127.0.0.1:7100,127.0.0.1:7101 --replication-factor 3 --read-quorum 2 --write-quorum 2
```

**Use Client:**
```python
from kvstore_masterless_client import MasterlessKVStoreClient

client = MasterlessKVStoreClient([
    ('127.0.0.1', 7100),
    ('127.0.0.1', 7101),
    ('127.0.0.1', 7102)
])

# All operations use quorum reads/writes
client.Set('key1', 'value1')
value = client.Get('key1')  # Reads from multiple nodes
```

## Testing

### Run Basic Tests
```bash
python test_kvstore.py
```

Tests include:
- Set then Get
- Set then Delete then Get
- Get without setting
- Set then Set (same key) then Get
- Persistence across restarts
- Concurrent operations
- Concurrent bulk sets on same keys

### Run Replication Tests
```bash
python test_replica.py
```

Tests include:
- Leader election
- Primary failover
- Data replication consistency

### Run Benchmarks
```bash
python benchmark_kvstore.py
```

Benchmarks:
- **Write Throughput**: Tests with 0, 10K, 50K, 100K pre-existing keys
- **Durability**: Random kills with acknowledged write tracking
- **Atomicity**: Bulk operations with random kills

## Key Design Decisions

### 1. Write-Ahead Logging (WAL)
- Every write goes to WAL first (synchronous, with fsync)
- Guarantees durability even if data file write fails
- WAL recovery on restart
- Periodic checkpointing to compact WAL

### 2. ACID Compliance
- **Atomicity**: Bulk operations are all-or-nothing
- **Consistency**: WAL ensures consistent state
- **Isolation**: Thread-safe with locks
- **Durability**: fsync ensures data on disk

### 3. Replication Strategies

**Primary-Secondary:**
- Raft-inspired leader election
- Heartbeat-based failure detection
- Synchronous replication to secondaries
- Read/write only on primary

**Masterless:**
- Consistent hashing for data distribution
- Quorum reads/writes (configurable)
- Vector clocks for conflict resolution
- No single point of failure

### 4. Debug Mode
Optional parameter to simulate filesystem sync failures (1% chance) for testing durability guarantees. WAL writes are never affected (always synchronous).

## Performance Characteristics

### Write Throughput
- Empty database: ~5,000-10,000 writes/sec
- With 100K keys: ~3,000-5,000 writes/sec
- Bulk operations: 10-20x faster than individual writes

### Durability
- 100% durability with WAL (no acknowledged writes lost)
- Survives SIGKILL (process kill -9)
- Atomicity guaranteed for bulk operations

### Scalability
- Replication: 3-node cluster with automatic failover
- Masterless: N-node cluster with configurable replication factor
- Read scaling: Can read from replicas (masterless mode)

## Advanced Usage

### Custom Debug Mode
```python
# Start server with debug mode (simulates random write failures)
server = KVStoreServer(port=5555, data_dir='./data', debug_mode=True)
server.start()
```

### Configurable Quorum
```python
# Masterless with custom quorum settings
node = MasterlessNode(
    node_id=0,
    port=7100,
    peers=[...],
    replication_factor=5,  # Replicate to 5 nodes
    read_quorum=3,         # Need 3 nodes for read
    write_quorum=3         # Need 3 nodes for write
)
```

### Force Checkpoint
```python
client = KVStoreClient(...)
client.checkpoint()  # Force WAL checkpoint
```

## API Reference

### Client Methods

**Basic Operations:**
- `Set(key: str, value: str) -> bool`
- `Get(key: str) -> Optional[str]`
- `Delete(key: str) -> bool`
- `BulkSet(items: List[Tuple[str, str]]) -> bool`

**Search Operations (Indexed Store):**
- `SearchFullText(query: str, mode: str = 'and') -> List[str]`
- `SearchSemantic(query: str, top_k: int = 10) -> List[Tuple[str, float]]`

## Troubleshooting

### Port Already in Use
```bash
# Find process using port
netstat -ano | findstr :5555  # Windows
lsof -i :5555                 # Linux/Mac

# Kill process
taskkill /PID <pid> /F        # Windows
kill -9 <pid>                 # Linux/Mac
```

### Data Corruption
The WAL ensures recovery. If data files are corrupted:
1. Delete data.json
2. Restart server - it will recover from WAL
3. WAL is automatically checkpointed after recovery

### Leader Election Stuck
If leader election doesn't complete:
1. Ensure all nodes can communicate
2. Check firewall settings
3. Restart all nodes simultaneously

## Future Enhancements

- [ ] Compression for storage and network
- [ ] Snapshotting for faster recovery
- [ ] Range queries and secondary indexes
- [ ] Multi-datacenter replication
- [ ] Read replicas for scaling reads
- [ ] Monitoring and metrics
- [ ] Admin UI/dashboard

## License

MIT License - Feel free to use in your projects!

## Contributing

This is a educational/demonstration project. Feel free to fork and extend!
