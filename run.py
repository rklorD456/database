"""
Run Helper - Easy commands to run different parts of the system
"""

import sys
import subprocess
import os


def print_menu():
    print("""
╔══════════════════════════════════════════════════════════════════╗
║       DISTRIBUTED KEY-VALUE STORE - RUN HELPER                   ║
╚══════════════════════════════════════════════════════════════════╝

Choose what to run:

  1. Demo - Complete demonstration of all features
  2. Tests - Run all tests
  3. Benchmarks - Run performance benchmarks
  
  4. Start Basic Server (port 5555)
  5. Start Indexed Server (port 5565)
  
  6. Start Replicated Cluster (3 nodes on ports 6100-6102)
  7. Start Masterless Cluster (3 nodes on ports 7100-7102)
  
  8. View README
  9. View Quick Start Guide
  
  0. Exit

""")


def run_demo():
    print("\n🚀 Running complete demo...\n")
    subprocess.run([sys.executable, 'demo_all_features.py'])


def run_tests():
    print("\n🧪 Running tests...\n")
    print("=" * 70)
    print("Running basic tests...")
    print("=" * 70)
    subprocess.run([sys.executable, 'test_kvstore.py'])
    
    input("\n\nPress Enter to run replication tests...")
    print("\n" + "=" * 70)
    print("Running replication tests...")
    print("=" * 70)
    subprocess.run([sys.executable, 'test_replica.py'])
    
    input("\n\nPress Enter to run advanced features tests...")
    print("\n" + "=" * 70)
    print("Running advanced features tests...")
    print("=" * 70)
    subprocess.run([sys.executable, 'test_advanced_features.py'])


def run_benchmarks():
    print("\n📊 Running benchmarks...\n")
    subprocess.run([sys.executable, 'benchmark_kvstore.py'])


def start_basic_server():
    print("\n🔧 Starting Basic KV Store Server (port 5555)...")
    print("Press Ctrl+C to stop\n")
    subprocess.run([sys.executable, 'kvstore_server.py', '--port', '5555'])


def start_indexed_server():
    print("\n🔍 Starting Indexed KV Store Server (port 5565)...")
    print("Press Ctrl+C to stop\n")
    subprocess.run([sys.executable, 'kvstore_indexed.py', '--port', '5565'])


def start_replicated_cluster():
    print("\n🔄 Starting Replicated Cluster (3 nodes)...")
    print("""
You need to run these commands in 3 separate terminals:

Terminal 1:
  python kvstore_replica.py --node-id 0 --port 6100 --peers 127.0.0.1:6101,127.0.0.1:6102

Terminal 2:
  python kvstore_replica.py --node-id 1 --port 6101 --peers 127.0.0.1:6100,127.0.0.1:6102

Terminal 3:
  python kvstore_replica.py --node-id 2 --port 6102 --peers 127.0.0.1:6100,127.0.0.1:6101

Wait 5-10 seconds for leader election, then use the client!
    """)
    input("\nPress Enter to continue...")


def start_masterless_cluster():
    print("\n🌐 Starting Masterless Cluster (3 nodes)...")
    print("""
You need to run these commands in 3 separate terminals:

Terminal 1:
  python kvstore_masterless.py --node-id 0 --port 7100 --peers 127.0.0.1:7101,127.0.0.1:7102

Terminal 2:
  python kvstore_masterless.py --node-id 1 --port 7101 --peers 127.0.0.1:7100,127.0.0.1:7102

Terminal 3:
  python kvstore_masterless.py --node-id 2 --port 7102 --peers 127.0.0.1:7100,127.0.0.1:7101

Then use the client to connect to any node!
    """)
    input("\nPress Enter to continue...")


def view_readme():
    print("\n📖 README.md\n")
    if os.path.exists('README.md'):
        with open('README.md', 'r') as f:
            print(f.read())
    input("\n\nPress Enter to continue...")


def view_quickstart():
    print("\n⚡ QUICKSTART Guide\n")
    subprocess.run([sys.executable, 'QUICKSTART.py'])
    input("\n\nPress Enter to continue...")


def main():
    while True:
        print_menu()
        
        try:
            choice = input("Enter your choice (0-9): ").strip()
            
            if choice == '0':
                print("\n👋 Goodbye!\n")
                break
            elif choice == '1':
                run_demo()
            elif choice == '2':
                run_tests()
            elif choice == '3':
                run_benchmarks()
            elif choice == '4':
                start_basic_server()
            elif choice == '5':
                start_indexed_server()
            elif choice == '6':
                start_replicated_cluster()
            elif choice == '7':
                start_masterless_cluster()
            elif choice == '8':
                view_readme()
            elif choice == '9':
                view_quickstart()
            else:
                print("\n❌ Invalid choice. Please try again.\n")
                input("Press Enter to continue...")
        
        except KeyboardInterrupt:
            print("\n\n👋 Goodbye!\n")
            break
        except Exception as e:
            print(f"\n❌ Error: {e}\n")
            input("Press Enter to continue...")


if __name__ == '__main__':
    main()
