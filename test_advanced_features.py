"""
Tests for Indexed Store and Masterless Replication
"""

import unittest
import time
import os
import shutil
import subprocess
import sys
from typing import List


class TestIndexedStore(unittest.TestCase):
    """Test suite for indexed store with search"""
    
    @classmethod
    def setUpClass(cls):
        """Start indexed server"""
        cls.data_dir = './test_indexed_data'
        cls.host = '127.0.0.1'
        cls.port = 5570
        
        # Clean up old data
        if os.path.exists(cls.data_dir):
            shutil.rmtree(cls.data_dir)
        
        # Start server
        cls.server_process = subprocess.Popen(
            [sys.executable, 'kvstore_indexed.py', '--host', cls.host,
             '--port', str(cls.port), '--data-dir', cls.data_dir],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE
        )
        time.sleep(2)
    
    @classmethod
    def tearDownClass(cls):
        """Stop server and cleanup"""
        cls.server_process.terminate()
        cls.server_process.wait()
        time.sleep(1)
        
        if os.path.exists(cls.data_dir):
            shutil.rmtree(cls.data_dir)
    
    def test_01_fulltext_search(self):
        """Test full-text search"""
        from kvstore_indexed_client import IndexedKVStoreClient
        
        print("\n[TEST] Full-text search")
        
        client = IndexedKVStoreClient(host=self.host, port=self.port)
        
        # Add documents
        client.Set('doc1', 'The quick brown fox jumps over the lazy dog')
        client.Set('doc2', 'A fast brown fox leaps')
        client.Set('doc3', 'Python programming language')
        
        # Search for documents with both words
        results = client.SearchFullText('brown fox', mode='and')
        self.assertEqual(len(results), 2)
        self.assertIn('doc1', results)
        self.assertIn('doc2', results)
        
        # Search for documents with any word
        results = client.SearchFullText('python fox', mode='or')
        self.assertEqual(len(results), 3)
        
        client.close()
        print("✓ Full-text search works correctly")
    
    def test_02_semantic_search(self):
        """Test semantic search"""
        from kvstore_indexed_client import IndexedKVStoreClient
        
        print("\n[TEST] Semantic search")
        
        client = IndexedKVStoreClient(host=self.host, port=self.port)
        
        # Add documents
        client.Set('prog1', 'Python is great for programming')
        client.Set('prog2', 'Java is used for software development')
        client.Set('animal1', 'Dogs are friendly animals')
        
        # Search for programming-related content
        results = client.SearchSemantic('coding software', top_k=5, threshold=0.1)
        
        # Should find programming-related documents
        keys_found = [key for key, score in results]
        self.assertTrue('prog1' in keys_found or 'prog2' in keys_found)
        
        client.close()
        print("✓ Semantic search works correctly")


class TestMasterlessReplication(unittest.TestCase):
    """Test suite for masterless replication"""
    
    @classmethod
    def setUpClass(cls):
        """Start 3-node masterless cluster"""
        cls.data_dir = './test_masterless_data'
        cls.cluster_addresses = [
            ('127.0.0.1', 7200),
            ('127.0.0.1', 7201),
            ('127.0.0.1', 7202)
        ]
        
        # Clean up old data
        if os.path.exists(cls.data_dir):
            shutil.rmtree(cls.data_dir)
        
        # Start nodes
        cls.node_processes = []
        
        for i, (host, port) in enumerate(cls.cluster_addresses):
            peers = [f'{h}:{p}' for h, p in cls.cluster_addresses if p != port]
            peers_str = ','.join(peers)
            
            cmd = [
                sys.executable,
                'kvstore_masterless.py',
                '--node-id', str(i),
                '--port', str(port),
                '--peers', peers_str,
                '--data-dir', cls.data_dir,
                '--replication-factor', '3',
                '--read-quorum', '2',
                '--write-quorum', '2'
            ]
            
            process = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE
            )
            cls.node_processes.append(process)
            print(f"Started masterless node {i} on port {port}")
        
        # Wait for cluster to stabilize
        print("\nWaiting for cluster to stabilize...")
        time.sleep(3)
    
    @classmethod
    def tearDownClass(cls):
        """Stop all nodes and cleanup"""
        for i, process in enumerate(cls.node_processes):
            process.terminate()
            process.wait()
            print(f"Stopped node {i}")
        
        time.sleep(1)
        
        if os.path.exists(cls.data_dir):
            shutil.rmtree(cls.data_dir)
    
    def test_01_quorum_write_read(self):
        """Test quorum-based write and read"""
        from kvstore_masterless_client import MasterlessKVStoreClient
        
        print("\n[TEST] Quorum write and read")
        
        client = MasterlessKVStoreClient(self.cluster_addresses)
        
        # Write data
        success = client.Set('quorum_key1', 'quorum_value1')
        self.assertTrue(success)
        
        success = client.Set('quorum_key2', 'quorum_value2')
        self.assertTrue(success)
        
        # Read data
        value1 = client.Get('quorum_key1')
        self.assertEqual(value1, 'quorum_value1')
        
        value2 = client.Get('quorum_key2')
        self.assertEqual(value2, 'quorum_value2')
        
        print("✓ Quorum read/write works correctly")
    
    def test_02_concurrent_writes(self):
        """Test concurrent writes to same key"""
        from kvstore_masterless_client import MasterlessKVStoreClient
        import threading
        
        print("\n[TEST] Concurrent writes")
        
        def writer(client, key, value):
            client.Set(key, value)
        
        # Create multiple clients
        clients = [MasterlessKVStoreClient(self.cluster_addresses) for _ in range(3)]
        
        # Concurrent writes to same key
        threads = []
        for i, client in enumerate(clients):
            t = threading.Thread(target=writer, args=(client, 'concurrent_key', f'value_{i}'))
            threads.append(t)
            t.start()
        
        for t in threads:
            t.join()
        
        # Read final value (should be one of the written values)
        final_client = MasterlessKVStoreClient(self.cluster_addresses)
        value = final_client.Get('concurrent_key')
        
        # Value should exist and be one of the written values
        self.assertIsNotNone(value)
        self.assertTrue(value.startswith('value_'))
        
        print(f"✓ Concurrent writes handled (final value: {value})")
    
    def test_03_bulk_operations(self):
        """Test bulk operations in masterless mode"""
        from kvstore_masterless_client import MasterlessKVStoreClient
        
        print("\n[TEST] Bulk operations")
        
        client = MasterlessKVStoreClient(self.cluster_addresses)
        
        # Bulk set
        items = [
            ('bulk_key1', 'bulk_value1'),
            ('bulk_key2', 'bulk_value2'),
            ('bulk_key3', 'bulk_value3')
        ]
        
        success = client.BulkSet(items)
        self.assertTrue(success)
        
        # Verify all keys were set
        for key, expected_value in items:
            value = client.Get(key)
            self.assertEqual(value, expected_value)
        
        print("✓ Bulk operations work correctly")


def run_advanced_tests():
    """Run all advanced feature tests"""
    # Create test suite
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    
    # Add test classes
    suite.addTests(loader.loadTestsFromTestCase(TestIndexedStore))
    suite.addTests(loader.loadTestsFromTestCase(TestMasterlessReplication))
    
    # Run tests
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    
    # Print summary
    print("\n" + "="*70)
    print("ADVANCED FEATURES TEST SUMMARY")
    print("="*70)
    print(f"Tests run: {result.testsRun}")
    print(f"Successes: {result.testsRun - len(result.failures) - len(result.errors)}")
    print(f"Failures: {len(result.failures)}")
    print(f"Errors: {len(result.errors)}")
    print("="*70)
    
    return result.wasSuccessful()


if __name__ == '__main__':
    success = run_advanced_tests()
    sys.exit(0 if success else 1)
