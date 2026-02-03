"""
QUICKSTART GUIDE - Distributed Key-Value Store
===============================================

This guide will get you up and running in 5 minutes!

OPTION 1: Run the Complete Demo
================================

The easiest way to see all features:

    python demo_all_features.py

This will demonstrate:
- Basic operations with persistence
- Full-text and semantic search
- Replicated cluster with failover
- Masterless replication with quorum


OPTION 2: Step-by-Step Manual Testing
======================================

1. BASIC KEY-VALUE STORE
------------------------

Terminal 1 - Start Server:
    python kvstore_server.py --port 5555

Terminal 2 - Use Client:
    python
    >>> from kvstore_client import KVStoreClient
    >>> client = KVStoreClient(port=5555)
    >>> client.Set('hello', 'world')
    >>> print(client.Get('hello'))
    world
    >>> client.close()


2. REPLICATED CLUSTER (3 NODES)
--------------------------------

Terminal 1 - Node 0:
    python kvstore_replica.py --node-id 0 --port 6100 --peers 127.0.0.1:6101,127.0.0.1:6102

Terminal 2 - Node 1:
    python kvstore_replica.py --node-id 1 --port 6101 --peers 127.0.0.1:6100,127.0.0.1:6102

Terminal 3 - Node 2:
    python kvstore_replica.py --node-id 2 --port 6102 --peers 127.0.0.1:6100,127.0.0.1:6101

Wait 5 seconds for leader election, then in Terminal 4:
    python
    >>> from kvstore_replica_client import ReplicatedKVStoreClient
    >>> client = ReplicatedKVStoreClient([
    ...     ('127.0.0.1', 6100),
    ...     ('127.0.0.1', 6101),
    ...     ('127.0.0.1', 6102)
    ... ])
    >>> client.Set('replicated', 'data')
    >>> print(client.Get('replicated'))
    data


3. INDEXED STORE WITH SEARCH
-----------------------------

Terminal 1 - Start Server:
    python kvstore_indexed.py --port 5565

Terminal 2 - Use Client:
    python
    >>> from kvstore_indexed_client import IndexedKVStoreClient
    >>> client = IndexedKVStoreClient(port=5565)
    >>> 
    >>> # Add documents
    >>> client.Set('doc1', 'Python programming is fun')
    >>> client.Set('doc2', 'Java programming is powerful')
    >>> 
    >>> # Full-text search
    >>> results = client.SearchFullText('programming', mode='or')
    >>> print(results)
    ['doc1', 'doc2']
    >>> 
    >>> # Semantic search
    >>> results = client.SearchSemantic('coding', top_k=5)
    >>> for key, score in results:
    ...     print(f"{key}: {score:.3f}")


4. MASTERLESS CLUSTER
----------------------

Terminal 1 - Node 0:
    python kvstore_masterless.py --node-id 0 --port 7100 --peers 127.0.0.1:7101,127.0.0.1:7102

Terminal 2 - Node 1:
    python kvstore_masterless.py --node-id 1 --port 7101 --peers 127.0.0.1:7100,127.0.0.1:7102

Terminal 3 - Node 2:
    python kvstore_masterless.py --node-id 2 --port 7102 --peers 127.0.0.1:7100,127.0.0.1:7101

Terminal 4 - Use Client:
    python
    >>> from kvstore_masterless_client import MasterlessKVStoreClient
    >>> client = MasterlessKVStoreClient([
    ...     ('127.0.0.1', 7100),
    ...     ('127.0.0.1', 7101),
    ...     ('127.0.0.1', 7102)
    ... ])
    >>> client.Set('key', 'value')  # Uses quorum write
    >>> print(client.Get('key'))    # Uses quorum read
    value


OPTION 3: Run Tests
====================

Run all tests:
    python test_kvstore.py

Run replication tests:
    python test_replica.py

Run benchmarks:
    python benchmark_kvstore.py


COMMON ISSUES
=============

Port Already in Use:
    # Windows
    netstat -ano | findstr :5555
    taskkill /PID <pid> /F
    
    # Linux/Mac
    lsof -i :5555
    kill -9 <pid>

Cannot Connect to Server:
    - Make sure server is running
    - Check firewall settings
    - Try 127.0.0.1 instead of localhost

Cluster Doesn't Elect Leader:
    - Make sure all 3 nodes are running
    - Wait at least 5-10 seconds
    - Check that ports are not blocked


NEXT STEPS
==========

1. Read README.md for detailed documentation
2. Explore the source code to understand implementation
3. Try modifying configurations (ports, quorum settings, etc.)
4. Experiment with killing nodes to test fault tolerance
5. Run benchmarks to see performance characteristics


ARCHITECTURE OVERVIEW
======================

Files:
    kvstore_server.py              - Basic server with WAL
    kvstore_client.py              - Basic client
    kvstore_replica.py             - Replicated cluster node
    kvstore_replica_client.py      - Replicated cluster client
    kvstore_indexed.py             - Indexed store with search
    kvstore_indexed_client.py      - Indexed store client
    kvstore_masterless.py          - Masterless replication node
    kvstore_masterless_client.py   - Masterless client
    test_kvstore.py                - Tests
    benchmark_kvstore.py           - Benchmarks
    demo_all_features.py           - Complete demo

Key Features:
    ✓ ACID compliance with Write-Ahead Logging
    ✓ 100% durability (survives crashes)
    ✓ Primary-secondary replication
    ✓ Automatic leader election
    ✓ Full-text search
    ✓ Semantic search with embeddings
    ✓ Masterless replication (Dynamo-style)
    ✓ Quorum-based reads/writes
    ✓ Vector clocks for conflict resolution


CONTACT & SUPPORT
=================

For questions, issues, or contributions:
- Read the code - it's well-commented!
- Check README.md for detailed documentation
- Experiment and learn!

Happy coding! 🚀
"""

if __name__ == '__main__':
    print(__doc__)
