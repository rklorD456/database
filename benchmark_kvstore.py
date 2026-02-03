"""
Benchmarks for Key-Value Store
Tests write throughput and durability under various conditions
"""

import time
import os
import shutil
import threading
import signal
import subprocess
import sys
from typing import List, Set
from kvstore_client import KVStoreClient
from kvstore_server import KVStoreServer


class WriteThroughputBenchmark:
    """Benchmark write throughput with varying data sizes"""
    
    def __init__(self, host='127.0.0.1', port=5559):
        self.host = host
        self.port = port
        self.data_dir = './benchmark_data'
    
    def setup(self):
        """Setup benchmark environment"""
        if os.path.exists(self.data_dir):
            shutil.rmtree(self.data_dir)
        
        self.server = KVStoreServer(
            host=self.host,
            port=self.port,
            data_dir=self.data_dir,
            debug_mode=False
        )
        self.server_thread = threading.Thread(target=self.server.start, daemon=True)
        self.server_thread.start()
        time.sleep(1)
    
    def teardown(self):
        """Cleanup benchmark environment"""
        self.server.stop()
        time.sleep(1)
        if os.path.exists(self.data_dir):
            shutil.rmtree(self.data_dir)
    
    def benchmark_single_writes(self, num_existing_keys: int, num_new_writes: int) -> float:
        """Benchmark single write operations"""
        client = KVStoreClient(host=self.host, port=self.port)
        
        # Pre-populate with existing data
        if num_existing_keys > 0:
            print(f"  Pre-populating with {num_existing_keys} keys...")
            items = [(f'existing_key_{i}', f'existing_value_{i}') 
                    for i in range(num_existing_keys)]
            # Bulk insert in chunks
            chunk_size = 1000
            for i in range(0, len(items), chunk_size):
                client.BulkSet(items[i:i+chunk_size])
        
        # Benchmark new writes
        print(f"  Benchmarking {num_new_writes} new writes...")
        start_time = time.time()
        
        for i in range(num_new_writes):
            client.Set(f'benchmark_key_{i}', f'benchmark_value_{i}')
        
        end_time = time.time()
        duration = end_time - start_time
        throughput = num_new_writes / duration
        
        client.close()
        return throughput
    
    def benchmark_bulk_writes(self, num_existing_keys: int, num_new_writes: int, 
                             bulk_size: int = 100) -> float:
        """Benchmark bulk write operations"""
        client = KVStoreClient(host=self.host, port=self.port)
        
        # Pre-populate with existing data
        if num_existing_keys > 0:
            print(f"  Pre-populating with {num_existing_keys} keys...")
            items = [(f'existing_key_{i}', f'existing_value_{i}') 
                    for i in range(num_existing_keys)]
            chunk_size = 1000
            for i in range(0, len(items), chunk_size):
                client.BulkSet(items[i:i+chunk_size])
        
        # Benchmark bulk writes
        print(f"  Benchmarking {num_new_writes} new writes in bulks of {bulk_size}...")
        start_time = time.time()
        
        for i in range(0, num_new_writes, bulk_size):
            items = [(f'bulk_benchmark_key_{j}', f'bulk_benchmark_value_{j}') 
                    for j in range(i, min(i + bulk_size, num_new_writes))]
            client.BulkSet(items)
        
        end_time = time.time()
        duration = end_time - start_time
        throughput = num_new_writes / duration
        
        client.close()
        return throughput
    
    def run_all_benchmarks(self):
        """Run all write throughput benchmarks"""
        print("\n" + "="*70)
        print("WRITE THROUGHPUT BENCHMARKS")
        print("="*70)
        
        # Test scenarios with varying pre-existing data sizes
        scenarios = [
            (0, 1000, "Empty database"),
            (10000, 1000, "10K existing keys"),
            (50000, 1000, "50K existing keys"),
            (100000, 1000, "100K existing keys"),
        ]
        
        for existing, new_writes, description in scenarios:
            print(f"\n[SCENARIO] {description}")
            
            # Single writes
            print(f"Single writes:")
            throughput = self.benchmark_single_writes(existing, new_writes)
            print(f"  Throughput: {throughput:.2f} writes/second")
            
            # Reset for bulk test
            self.teardown()
            self.setup()
            
            # Bulk writes
            print(f"Bulk writes (batch size 100):")
            throughput = self.benchmark_bulk_writes(existing, new_writes, bulk_size=100)
            print(f"  Throughput: {throughput:.2f} writes/second")
            
            # Reset for next scenario
            self.teardown()
            self.setup()


class DurabilityBenchmark:
    """Benchmark durability with random kills"""
    
    def __init__(self):
        self.data_dir = './durability_benchmark'
        self.host = '127.0.0.1'
        self.port = 5560
        self.acknowledged_keys: Set[str] = set()
        self.lock = threading.Lock()
        self.server_process = None
    
    def start_server_process(self):
        """Start server in separate process"""
        if os.path.exists(self.data_dir):
            shutil.rmtree(self.data_dir)
        
        # Start server as subprocess
        cmd = [
            sys.executable,
            'kvstore_server.py',
            '--host', self.host,
            '--port', str(self.port),
            '--data-dir', self.data_dir
        ]
        
        self.server_process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        time.sleep(2)  # Wait for server to start
    
    def kill_server_process(self):
        """Kill server process with SIGKILL"""
        if self.server_process:
            if sys.platform == 'win32':
                # Windows: use taskkill with /F flag
                subprocess.run(['taskkill', '/F', '/T', '/PID', str(self.server_process.pid)],
                             capture_output=True)
            else:
                # Unix: use SIGKILL
                os.kill(self.server_process.pid, signal.SIGKILL)
            
            self.server_process.wait()
            self.server_process = None
            time.sleep(1)
    
    def writer_thread(self, thread_id: int, num_writes: int, results: list):
        """Writer thread that adds data and tracks acknowledgments"""
        try:
            client = KVStoreClient(host=self.host, port=self.port)
            
            for i in range(num_writes):
                key = f'durability_key_{thread_id}_{i}'
                value = f'durability_value_{thread_id}_{i}'
                
                try:
                    success = client.Set(key, value)
                    if success:
                        with self.lock:
                            self.acknowledged_keys.add(key)
                except Exception as e:
                    # Server might have been killed
                    break
                
                time.sleep(0.001)  # Small delay to allow for kills
            
            client.close()
            results.append(('writer', thread_id, len(self.acknowledged_keys)))
            
        except Exception as e:
            results.append(('writer_error', thread_id, str(e)))
    
    def killer_thread(self, num_kills: int, kill_interval: float, results: list):
        """Killer thread that randomly kills the server"""
        for i in range(num_kills):
            time.sleep(kill_interval)
            
            print(f"  [KILL {i+1}/{num_kills}] Killing server with SIGKILL...")
            self.kill_server_process()
            
            # Restart server
            print(f"  [KILL {i+1}/{num_kills}] Restarting server...")
            self.start_server_process()
        
        results.append(('killer', num_kills, 'completed'))
    
    def verify_durability(self) -> tuple:
        """Verify which acknowledged keys were persisted"""
        try:
            client = KVStoreClient(host=self.host, port=self.port)
            
            lost_keys = []
            persisted_keys = []
            
            for key in self.acknowledged_keys:
                value = client.Get(key)
                if value is None:
                    lost_keys.append(key)
                else:
                    persisted_keys.append(key)
            
            client.close()
            return persisted_keys, lost_keys
            
        except Exception as e:
            print(f"Error verifying durability: {e}")
            return [], list(self.acknowledged_keys)
    
    def run_durability_test(self, num_writers: int = 3, writes_per_writer: int = 500,
                           num_kills: int = 5, test_duration: float = 15.0):
        """Run durability test with random kills"""
        print("\n" + "="*70)
        print("DURABILITY BENCHMARK (with random SIGKILL)")
        print("="*70)
        
        print(f"\nConfiguration:")
        print(f"  Writers: {num_writers}")
        print(f"  Writes per writer: {writes_per_writer}")
        print(f"  Random kills: {num_kills}")
        print(f"  Test duration: ~{test_duration}s")
        
        # Start server
        print("\nStarting server...")
        self.start_server_process()
        
        # Start threads
        results = []
        threads = []
        
        # Start writer threads
        print(f"Starting {num_writers} writer threads...")
        for i in range(num_writers):
            t = threading.Thread(
                target=self.writer_thread,
                args=(i, writes_per_writer, results)
            )
            threads.append(t)
            t.start()
        
        # Start killer thread
        kill_interval = test_duration / num_kills
        print(f"Starting killer thread (kills every ~{kill_interval:.2f}s)...")
        killer = threading.Thread(
            target=self.killer_thread,
            args=(num_kills, kill_interval, results)
        )
        killer.start()
        threads.append(killer)
        
        # Wait for all threads
        print("\nRunning test...")
        for t in threads:
            t.join()
        
        print("\nTest completed. Verifying durability...")
        time.sleep(2)  # Let server stabilize
        
        # Verify durability
        persisted, lost = self.verify_durability()
        
        # Print results
        print("\n" + "="*70)
        print("DURABILITY RESULTS")
        print("="*70)
        print(f"Total acknowledged writes: {len(self.acknowledged_keys)}")
        print(f"Keys persisted: {len(persisted)}")
        print(f"Keys lost: {len(lost)}")
        print(f"Durability: {len(persisted) / len(self.acknowledged_keys) * 100:.2f}%")
        
        if lost:
            print(f"\nLost keys (first 10): {lost[:10]}")
        
        # Cleanup
        self.kill_server_process()
        if os.path.exists(self.data_dir):
            shutil.rmtree(self.data_dir)
        
        return len(persisted), len(lost), len(self.acknowledged_keys)


class AtomicityBenchmark:
    """Benchmark atomicity of bulk operations with random kills"""
    
    def __init__(self):
        self.data_dir = './atomicity_benchmark'
        self.host = '127.0.0.1'
        self.port = 5561
        self.server_process = None
    
    def start_server_process(self):
        """Start server in separate process"""
        if os.path.exists(self.data_dir):
            shutil.rmtree(self.data_dir)
        
        cmd = [
            sys.executable,
            'kvstore_server.py',
            '--host', self.host,
            '--port', str(self.port),
            '--data-dir', self.data_dir
        ]
        
        self.server_process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        time.sleep(2)
    
    def kill_server_process(self):
        """Kill server process with SIGKILL"""
        if self.server_process:
            if sys.platform == 'win32':
                subprocess.run(['taskkill', '/F', '/T', '/PID', str(self.server_process.pid)],
                             capture_output=True)
            else:
                os.kill(self.server_process.pid, signal.SIGKILL)
            
            self.server_process.wait()
            self.server_process = None
            time.sleep(1)
    
    def run_atomicity_test(self):
        """Test atomicity of bulk operations with random kills"""
        print("\n" + "="*70)
        print("ATOMICITY BENCHMARK (Bulk writes with SIGKILL)")
        print("="*70)
        
        print("\nStarting server...")
        self.start_server_process()
        
        # Perform bulk writes with kills in between
        num_bulk_ops = 10
        bulk_size = 100
        
        client = KVStoreClient(host=self.host, port=self.port)
        
        for i in range(num_bulk_ops):
            items = [(f'atomic_key_{i}_{j}', f'atomic_value_{i}_{j}') 
                    for j in range(bulk_size)]
            
            print(f"\nBulk operation {i+1}/{num_bulk_ops} ({bulk_size} keys)...")
            
            try:
                client.BulkSet(items)
                print(f"  Acknowledged")
                
                # Random kill after some operations
                if i == 3 or i == 7:
                    print(f"  Killing server after operation {i+1}...")
                    client.close()
                    self.kill_server_process()
                    
                    print(f"  Restarting server...")
                    self.start_server_process()
                    client = KVStoreClient(host=self.host, port=self.port)
            
            except Exception as e:
                print(f"  Error: {e}")
                # Restart and reconnect
                self.kill_server_process()
                self.start_server_process()
                client = KVStoreClient(host=self.host, port=self.port)
        
        # Verify atomicity
        print("\nVerifying atomicity...")
        all_keys = client.get_all_keys()
        
        # Check each bulk operation
        atomic_ops = 0
        partial_ops = 0
        missing_ops = 0
        
        for i in range(num_bulk_ops):
            keys_in_op = [f'atomic_key_{i}_{j}' for j in range(bulk_size)]
            found_keys = [k for k in keys_in_op if k in all_keys]
            
            if len(found_keys) == bulk_size:
                atomic_ops += 1
            elif len(found_keys) == 0:
                missing_ops += 1
            else:
                partial_ops += 1
                print(f"  ⚠ Bulk op {i}: Partial write ({len(found_keys)}/{bulk_size} keys)")
        
        print("\n" + "="*70)
        print("ATOMICITY RESULTS")
        print("="*70)
        print(f"Total bulk operations: {num_bulk_ops}")
        print(f"Fully atomic (all or nothing): {atomic_ops + missing_ops}")
        print(f"Partial writes (violated atomicity): {partial_ops}")
        print(f"Atomicity guarantee: {(atomic_ops + missing_ops) / num_bulk_ops * 100:.2f}%")
        
        client.close()
        self.kill_server_process()
        
        if os.path.exists(self.data_dir):
            shutil.rmtree(self.data_dir)


def main():
    """Run all benchmarks"""
    print("\n" + "="*70)
    print("KEY-VALUE STORE BENCHMARKS")
    print("="*70)
    
    # Write throughput benchmarks
    print("\n[1/3] Running write throughput benchmarks...")
    throughput_bench = WriteThroughputBenchmark()
    throughput_bench.setup()
    try:
        throughput_bench.run_all_benchmarks()
    finally:
        throughput_bench.teardown()
    
    print("\n" + "="*70)
    
    # Durability benchmarks
    print("\n[2/3] Running durability benchmarks...")
    durability_bench = DurabilityBenchmark()
    try:
        durability_bench.run_durability_test(
            num_writers=3,
            writes_per_writer=300,
            num_kills=5,
            test_duration=15.0
        )
    except Exception as e:
        print(f"Durability benchmark error: {e}")
        import traceback
        traceback.print_exc()
    
    print("\n" + "="*70)
    
    # Atomicity benchmarks
    print("\n[3/3] Running atomicity benchmarks...")
    atomicity_bench = AtomicityBenchmark()
    try:
        atomicity_bench.run_atomicity_test()
    except Exception as e:
        print(f"Atomicity benchmark error: {e}")
        import traceback
        traceback.print_exc()
    
    print("\n" + "="*70)
    print("ALL BENCHMARKS COMPLETED")
    print("="*70)


if __name__ == '__main__':
    main()
