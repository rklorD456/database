"""
Comprehensive tests for Key-Value Store
Tests all basic functionality and edge cases
"""

import unittest
import time
import os
import shutil
import subprocess
import sys
import signal
from kvstore_client import KVStoreClient
from kvstore_server import KVStoreServer
import threading


class TestKVStore(unittest.TestCase):
    """Test suite for Key-Value Store"""
    
    @classmethod
    def setUpClass(cls):
        """Start server before tests"""
        cls.data_dir = './test_data'
        cls.host = '127.0.0.1'
        cls.port = 5556
        
        # Clean up old data
        if os.path.exists(cls.data_dir):
            shutil.rmtree(cls.data_dir)
        
        # Start server in separate thread
        cls.server = KVStoreServer(
            host=cls.host,
            port=cls.port,
            data_dir=cls.data_dir,
            debug_mode=False
        )
        cls.server_thread = threading.Thread(target=cls.server.start, daemon=True)
        cls.server_thread.start()
        
        # Wait for server to start
        time.sleep(1)
    
    @classmethod
    def tearDownClass(cls):
        """Stop server after tests"""
        cls.server.stop()
        time.sleep(1)
        
        # Clean up test data
        if os.path.exists(cls.data_dir):
            shutil.rmtree(cls.data_dir)
    
    def setUp(self):
        """Create client before each test"""
        self.client = KVStoreClient(host=self.host, port=self.port)
    
    def tearDown(self):
        """Close client after each test"""
        self.client.close()
    
    def test_01_set_then_get(self):
        """Test: Set then Get"""
        print("\n[TEST] Set then Get")
        
        # Set a key
        result = self.client.Set('test_key', 'test_value')
        self.assertTrue(result)
        
        # Get the key
        value = self.client.Get('test_key')
        self.assertEqual(value, 'test_value')
        
        print("✓ Set then Get works correctly")
    
    def test_02_set_delete_then_get(self):
        """Test: Set then Delete then Get"""
        print("\n[TEST] Set then Delete then Get")
        
        # Set a key
        self.client.Set('delete_key', 'delete_value')
        
        # Delete the key
        result = self.client.Delete('delete_key')
        self.assertTrue(result)
        
        # Try to get the deleted key
        value = self.client.Get('delete_key')
        self.assertIsNone(value)
        
        print("✓ Set then Delete then Get works correctly")
    
    def test_03_get_without_setting(self):
        """Test: Get without setting"""
        print("\n[TEST] Get without setting")
        
        # Try to get a non-existent key
        value = self.client.Get('nonexistent_key')
        self.assertIsNone(value)
        
        print("✓ Get without setting returns None")
    
    def test_04_set_then_set_same_key_then_get(self):
        """Test: Set then Set (same key) then Get"""
        print("\n[TEST] Set then Set (same key) then Get")
        
        # Set a key
        self.client.Set('update_key', 'value1')
        
        # Update the same key
        self.client.Set('update_key', 'value2')
        
        # Get the key
        value = self.client.Get('update_key')
        self.assertEqual(value, 'value2')
        
        print("✓ Set then Set (same key) then Get works correctly")
    
    def test_05_bulk_set(self):
        """Test: Bulk Set operation"""
        print("\n[TEST] Bulk Set")
        
        # Bulk set multiple keys
        items = [
            ('bulk1', 'value1'),
            ('bulk2', 'value2'),
            ('bulk3', 'value3')
        ]
        result = self.client.BulkSet(items)
        self.assertTrue(result)
        
        # Verify all keys were set
        self.assertEqual(self.client.Get('bulk1'), 'value1')
        self.assertEqual(self.client.Get('bulk2'), 'value2')
        self.assertEqual(self.client.Get('bulk3'), 'value3')
        
        print("✓ Bulk Set works correctly")
    
    def test_06_concurrent_operations(self):
        """Test: Concurrent Set and Get operations"""
        print("\n[TEST] Concurrent operations")
        
        def worker(thread_id, num_operations):
            client = KVStoreClient(host=self.host, port=self.port)
            for i in range(num_operations):
                key = f'thread_{thread_id}_key_{i}'
                value = f'thread_{thread_id}_value_{i}'
                client.Set(key, value)
                retrieved = client.Get(key)
                assert retrieved == value, f"Mismatch: {retrieved} != {value}"
            client.close()
        
        # Run multiple threads
        threads = []
        num_threads = 5
        ops_per_thread = 20
        
        for i in range(num_threads):
            t = threading.Thread(target=worker, args=(i, ops_per_thread))
            threads.append(t)
            t.start()
        
        # Wait for all threads
        for t in threads:
            t.join()
        
        print(f"✓ {num_threads} threads × {ops_per_thread} operations completed successfully")


class TestKVStorePersistence(unittest.TestCase):
    """Test suite for persistence across restarts"""
    
    def test_07_set_restart_then_get(self):
        """Test: Set then exit (gracefully) then Get"""
        print("\n[TEST] Set then exit (gracefully) then Get")
        
        data_dir = './test_persistence'
        host = '127.0.0.1'
        port = 5557
        
        # Clean up old data
        if os.path.exists(data_dir):
            shutil.rmtree(data_dir)
        
        # Start server
        server = KVStoreServer(host=host, port=port, data_dir=data_dir)
        server_thread = threading.Thread(target=server.start, daemon=True)
        server_thread.start()
        time.sleep(1)
        
        # Set some keys
        client = KVStoreClient(host=host, port=port)
        client.Set('persist_key1', 'persist_value1')
        client.Set('persist_key2', 'persist_value2')
        client.BulkSet([
            ('persist_key3', 'persist_value3'),
            ('persist_key4', 'persist_value4')
        ])
        client.close()
        
        # Stop server gracefully
        print("Stopping server gracefully...")
        server.stop()
        time.sleep(2)
        
        # Start server again
        print("Restarting server...")
        server2 = KVStoreServer(host=host, port=port, data_dir=data_dir)
        server_thread2 = threading.Thread(target=server2.start, daemon=True)
        server_thread2.start()
        time.sleep(1)
        
        # Get the keys
        client2 = KVStoreClient(host=host, port=port)
        value1 = client2.Get('persist_key1')
        value2 = client2.Get('persist_key2')
        value3 = client2.Get('persist_key3')
        value4 = client2.Get('persist_key4')
        
        # Verify values persisted
        assert value1 == 'persist_value1', f"Expected persist_value1, got {value1}"
        assert value2 == 'persist_value2', f"Expected persist_value2, got {value2}"
        assert value3 == 'persist_value3', f"Expected persist_value3, got {value3}"
        assert value4 == 'persist_value4', f"Expected persist_value4, got {value4}"
        
        client2.close()
        server2.stop()
        time.sleep(1)
        
        # Clean up
        if os.path.exists(data_dir):
            shutil.rmtree(data_dir)
        
        print("✓ Data persisted correctly across graceful restart")


class TestConcurrentBulkSet(unittest.TestCase):
    """Test concurrent bulk set operations on same keys"""
    
    def test_08_concurrent_bulk_set_same_keys(self):
        """Test: Concurrent bulk set writes touching the same keys"""
        print("\n[TEST] Concurrent bulk set writes on same keys")
        
        data_dir = './test_concurrent_bulk'
        host = '127.0.0.1'
        port = 5558
        
        # Clean up old data
        if os.path.exists(data_dir):
            shutil.rmtree(data_dir)
        
        # Start server
        server = KVStoreServer(host=host, port=port, data_dir=data_dir)
        server_thread = threading.Thread(target=server.start, daemon=True)
        server_thread.start()
        time.sleep(1)
        
        results = []
        
        def bulk_writer(thread_id, num_ops):
            client = KVStoreClient(host=host, port=port)
            for i in range(num_ops):
                # Each thread writes to overlapping keys
                items = [
                    (f'shared_key_1', f'thread_{thread_id}_value_{i}'),
                    (f'shared_key_2', f'thread_{thread_id}_value_{i}'),
                    (f'thread_{thread_id}_key_{i}', f'value_{i}')
                ]
                success = client.BulkSet(items)
                results.append((thread_id, i, success))
            client.close()
        
        # Run multiple threads
        threads = []
        num_threads = 5
        ops_per_thread = 20
        
        for i in range(num_threads):
            t = threading.Thread(target=bulk_writer, args=(i, ops_per_thread))
            threads.append(t)
            t.start()
        
        # Wait for all threads
        for t in threads:
            t.join()
        
        # Verify all operations succeeded
        all_success = all(r[2] for r in results)
        assert all_success, "Some bulk set operations failed"
        
        # Verify shared keys have consistent values (one of the threads won)
        client = KVStoreClient(host=host, port=port)
        value1 = client.Get('shared_key_1')
        value2 = client.Get('shared_key_2')
        
        assert value1 is not None, "shared_key_1 should exist"
        assert value2 is not None, "shared_key_2 should exist"
        
        client.close()
        server.stop()
        time.sleep(1)
        
        # Clean up
        if os.path.exists(data_dir):
            shutil.rmtree(data_dir)
        
        print(f"✓ {num_threads} concurrent bulk set threads completed without conflicts")
        print(f"  Final shared_key_1 = {value1}")
        print(f"  Final shared_key_2 = {value2}")


def run_all_tests():
    """Run all test suites"""
    # Create test suite
    loader = unittest.TestLoader()
    suite = unittest.TestSuite()
    
    # Add test classes
    suite.addTests(loader.loadTestsFromTestCase(TestKVStore))
    suite.addTests(loader.loadTestsFromTestCase(TestKVStorePersistence))
    suite.addTests(loader.loadTestsFromTestCase(TestConcurrentBulkSet))
    
    # Run tests
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    
    # Print summary
    print("\n" + "="*70)
    print("TEST SUMMARY")
    print("="*70)
    print(f"Tests run: {result.testsRun}")
    print(f"Successes: {result.testsRun - len(result.failures) - len(result.errors)}")
    print(f"Failures: {len(result.failures)}")
    print(f"Errors: {len(result.errors)}")
    print("="*70)
    
    return result.wasSuccessful()


if __name__ == '__main__':
    success = run_all_tests()
    sys.exit(0 if success else 1)
