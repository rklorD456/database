"""
Tests for Replicated Key-Value Store Cluster
Tests replication, failover, and leader election
"""

import unittest
import time
import os
import shutil
import subprocess
import sys
import signal
from kvstore_replica_client import ReplicatedKVStoreClient


class TestReplicatedKVStore(unittest.TestCase):
    """Test suite for replicated KV store"""
    
    @classmethod
    def setUpClass(cls):
        """Start 3-node cluster"""
        cls.data_dir = './test_cluster_data'
        cls.cluster_addresses = [
            ('127.0.0.1', 6100),
            ('127.0.0.1', 6101),
            ('127.0.0.1', 6102)
        ]
        
        # Clean up old data
        if os.path.exists(cls.data_dir):
            shutil.rmtree(cls.data_dir)
        
        # Start nodes
        cls.node_processes = []
        
        # Node 0
        peers_0 = '127.0.0.1:6101,127.0.0.1:6102'
        cls._start_node(0, 6100, peers_0)
        
        # Node 1
        peers_1 = '127.0.0.1:6100,127.0.0.1:6102'
        cls._start_node(1, 6101, peers_1)
        
        # Node 2
        peers_2 = '127.0.0.1:6100,127.0.0.1:6101'
        cls._start_node(2, 6102, peers_2)
        
        # Wait for cluster to elect leader
        print("\nWaiting for leader election...")
        time.sleep(8)
    
    @classmethod
    def _start_node(cls, node_id, port, peers):
        """Start a cluster node"""
        cmd = [
            sys.executable,
            'kvstore_replica.py',
            '--node-id', str(node_id),
            '--port', str(port),
            '--peers', peers,
            '--data-dir', cls.data_dir
        ]
        
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        cls.node_processes.append(process)
        print(f"Started node {node_id} on port {port}")
    
    @classmethod
    def _kill_node(cls, node_index):
        """Kill a node with SIGKILL"""
        process = cls.node_processes[node_index]
        if process:
            if sys.platform == 'win32':
                subprocess.run(['taskkill', '/F', '/T', '/PID', str(process.pid)],
                             capture_output=True)
            else:
                os.kill(process.pid, signal.SIGKILL)
            process.wait()
            print(f"Killed node {node_index}")
    
    @classmethod
    def _restart_node(cls, node_index):
        """Restart a killed node"""
        node_id = node_index
        port = cls.cluster_addresses[node_index][1]
        
        # Determine peers
        all_peers = []
        for i, (host, p) in enumerate(cls.cluster_addresses):
            if i != node_index:
                all_peers.append(f'{host}:{p}')
        peers = ','.join(all_peers)
        
        cmd = [
            sys.executable,
            'kvstore_replica.py',
            '--node-id', str(node_id),
            '--port', str(port),
            '--peers', peers,
            '--data-dir', cls.data_dir
        ]
        
        process = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        cls.node_processes[node_index] = process
        print(f"Restarted node {node_index} on port {port}")
    
    @classmethod
    def tearDownClass(cls):
        """Stop all nodes"""
        for i, process in enumerate(cls.node_processes):
            if process:
                try:
                    cls._kill_node(i)
                except:
                    pass
        
        time.sleep(2)
        
        # Clean up
        if os.path.exists(cls.data_dir):
            shutil.rmtree(cls.data_dir)
    
    def test_01_basic_replication(self):
        """Test: Basic write and read from cluster"""
        print("\n[TEST] Basic replication")
        
        client = ReplicatedKVStoreClient(self.cluster_addresses)
        
        # Write data
        client.Set('replicated_key1', 'replicated_value1')
        client.Set('replicated_key2', 'replicated_value2')
        
        # Read data
        value1 = client.Get('replicated_key1')
        value2 = client.Get('replicated_key2')
        
        self.assertEqual(value1, 'replicated_value1')
        self.assertEqual(value2, 'replicated_value2')
        
        client.close()
        
        print("✓ Basic replication works")
    
    def test_02_primary_failover(self):
        """Test: Primary node fails and new leader is elected"""
        print("\n[TEST] Primary failover and leader election")
        
        client = ReplicatedKVStoreClient(self.cluster_addresses)
        
        # Write some data
        client.Set('failover_key1', 'failover_value1')
        print("Wrote initial data to primary")
        
        # Find current primary
        primary_node = None
        for i, (host, port) in enumerate(self.cluster_addresses):
            try:
                sock_test = client._get_node_status(host, port)
                if sock_test and sock_test.get('is_primary'):
                    primary_node = i
                    print(f"Current primary is node {i}")
                    break
            except:
                continue
        
        self.assertIsNotNone(primary_node, "Should have found a primary")
        
        # Kill the primary
        print(f"Killing primary node {primary_node}...")
        self._kill_node(primary_node)
        
        # Wait for election
        print("Waiting for new leader election...")
        time.sleep(10)
        
        # Try to write again (should succeed with new primary)
        print("Attempting write to new primary...")
        try:
            success = client.Set('failover_key2', 'failover_value2')
            self.assertTrue(success, "Write should succeed after failover")
        except Exception as e:
            self.fail(f"Write failed after failover: {e}")
        
        # Verify both keys exist
        value1 = client.Get('failover_key1')
        value2 = client.Get('failover_key2')
        
        self.assertEqual(value1, 'failover_value1', "Old data should be preserved")
        self.assertEqual(value2, 'failover_value2', "New data should be written")
        
        client.close()
        
        # Restart killed node
        print(f"Restarting node {primary_node}...")
        self._restart_node(primary_node)
        time.sleep(3)
        
        print("✓ Primary failover and leader election work correctly")
    
    def test_03_bulk_operations_in_cluster(self):
        """Test: Bulk operations in replicated cluster"""
        print("\n[TEST] Bulk operations in cluster")
        
        client = ReplicatedKVStoreClient(self.cluster_addresses)
        
        # Bulk set
        items = [(f'bulk_cluster_key_{i}', f'bulk_cluster_value_{i}') 
                for i in range(100)]
        
        success = client.BulkSet(items)
        self.assertTrue(success, "Bulk set should succeed")
        
        # Verify a few keys
        value_0 = client.Get('bulk_cluster_key_0')
        value_50 = client.Get('bulk_cluster_key_50')
        value_99 = client.Get('bulk_cluster_key_99')
        
        self.assertEqual(value_0, 'bulk_cluster_value_0')
        self.assertEqual(value_50, 'bulk_cluster_value_50')
        self.assertEqual(value_99, 'bulk_cluster_value_99')
        
        client.close()
        
        print("✓ Bulk operations work in cluster")


def run_replication_tests():
    """Run replication test suite"""
    loader = unittest.TestLoader()
    suite = loader.loadTestsFromTestCase(TestReplicatedKVStore)
    
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    
    print("\n" + "="*70)
    print("REPLICATION TEST SUMMARY")
    print("="*70)
    print(f"Tests run: {result.testsRun}")
    print(f"Successes: {result.testsRun - len(result.failures) - len(result.errors)}")
    print(f"Failures: {len(result.failures)}")
    print(f"Errors: {len(result.errors)}")
    print("="*70)
    
    return result.wasSuccessful()


if __name__ == '__main__':
    success = run_replication_tests()
    sys.exit(0 if success else 1)
