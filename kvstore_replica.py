"""
Replicated Key-Value Store with Primary-Secondary Architecture
Supports 3-node cluster with automatic leader election
"""

import socket
import threading
import json
import os
import time
import random
from typing import Dict, Any, Optional, List, Tuple
from kvstore_server import KVStore, WriteAheadLog


class ReplicaNode:
    """Node in the replicated cluster"""
    
    def __init__(self, node_id: int, host: str, port: int, 
                 peer_addresses: List[Tuple[str, int]], data_dir: str, 
                 debug_mode: bool = False):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.peer_addresses = peer_addresses
        self.data_dir = data_dir
        self.debug_mode = debug_mode
        
        # Node state
        self.is_primary = False
        self.primary_id = None
        self.primary_address = None
        self.term = 0  # Election term
        self.voted_for = None
        self.last_heartbeat = time.time()
        
        # Create data directory
        os.makedirs(data_dir, exist_ok=True)
        
        # Initialize store
        data_file = os.path.join(data_dir, f'kvstore_{node_id}.json')
        wal_file = os.path.join(data_dir, f'wal_{node_id}.log')
        self.store = KVStore(data_file, wal_file, debug_mode)
        
        # Server socket
        self.server_socket = None
        self.running = False
        self.election_timeout = random.uniform(3.0, 6.0)
        
        # Locks
        self.state_lock = threading.RLock()
        
        print(f"[Node {node_id}] Initialized on {host}:{port}")
    
    def start(self) -> None:
        """Start the node"""
        self.running = True
        
        # Start server for client and peer requests
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server_socket.bind((self.host, self.port))
        self.server_socket.listen(10)
        
        print(f"[Node {self.node_id}] Server started on {self.host}:{self.port}")
        
        # Start background threads
        threading.Thread(target=self._accept_connections, daemon=True).start()
        threading.Thread(target=self._election_timer, daemon=True).start()
        threading.Thread(target=self._heartbeat_sender, daemon=True).start()
    
    def _accept_connections(self) -> None:
        """Accept client and peer connections"""
        while self.running:
            try:
                self.server_socket.settimeout(1.0)
                client_socket, address = self.server_socket.accept()
                threading.Thread(
                    target=self._handle_connection,
                    args=(client_socket,),
                    daemon=True
                ).start()
            except socket.timeout:
                continue
            except OSError:
                break
    
    def _handle_connection(self, client_socket: socket.socket) -> None:
        """Handle client or peer connection"""
        try:
            buffer = b""
            while True:
                chunk = client_socket.recv(4096)
                if not chunk:
                    break
                
                buffer += chunk
                
                while b'\n' in buffer:
                    message, buffer = buffer.split(b'\n', 1)
                    try:
                        request = json.loads(message.decode('utf-8'))
                        response = self._process_request(request)
                        response_data = json.dumps(response) + '\n'
                        client_socket.sendall(response_data.encode('utf-8'))
                    except (json.JSONDecodeError, UnicodeDecodeError) as e:
                        error_response = json.dumps({'status': 'error', 'message': str(e)}) + '\n'
                        client_socket.sendall(error_response.encode('utf-8'))
        
        except Exception as e:
            pass
        finally:
            client_socket.close()
    
    def _process_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """Process client or peer request"""
        command = request.get('command')
        
        # Peer-to-peer commands
        if command == 'request_vote':
            return self._handle_vote_request(request)
        elif command == 'heartbeat':
            return self._handle_heartbeat(request)
        elif command == 'replicate':
            return self._handle_replication(request)
        elif command == 'get_status':
            return self._handle_get_status()
        
        # Client commands (only primary handles writes)
        elif command in ['set', 'delete', 'bulk_set']:
            if not self.is_primary:
                # Redirect to primary
                return {
                    'status': 'redirect',
                    'primary_id': self.primary_id,
                    'primary_address': self.primary_address
                }
            
            # Process write and replicate to secondaries
            if command == 'set':
                key = request.get('key')
                value = request.get('value')
                if key is None or value is None:
                    return {'status': 'error', 'message': 'Missing key or value'}
                
                success = self.store.set(key, value)
                if success:
                    self._replicate_to_secondaries({'command': 'replicate', 'op': 'set', 
                                                   'key': key, 'value': value})
                return {'status': 'ok' if success else 'error'}
            
            elif command == 'delete':
                key = request.get('key')
                if key is None:
                    return {'status': 'error', 'message': 'Missing key'}
                
                success = self.store.delete(key)
                if success:
                    self._replicate_to_secondaries({'command': 'replicate', 'op': 'delete', 
                                                   'key': key})
                return {'status': 'ok' if success else 'not_found'}
            
            elif command == 'bulk_set':
                items = request.get('items')
                if not items or not isinstance(items, list):
                    return {'status': 'error', 'message': 'Missing or invalid items'}
                
                success = self.store.bulk_set(items)
                if success:
                    self._replicate_to_secondaries({'command': 'replicate', 'op': 'bulk_set', 
                                                   'items': items})
                return {'status': 'ok' if success else 'error'}
        
        elif command == 'get':
            # Reads can go to primary or secondary (for now, only primary)
            if not self.is_primary:
                return {
                    'status': 'redirect',
                    'primary_id': self.primary_id,
                    'primary_address': self.primary_address
                }
            
            key = request.get('key')
            if key is None:
                return {'status': 'error', 'message': 'Missing key'}
            
            value = self.store.get(key)
            if value is None:
                return {'status': 'not_found'}
            return {'status': 'ok', 'value': value}
        
        elif command == 'get_all_keys':
            if not self.is_primary:
                return {
                    'status': 'redirect',
                    'primary_id': self.primary_id,
                    'primary_address': self.primary_address
                }
            
            keys = self.store.get_all_keys()
            return {'status': 'ok', 'keys': keys}
        
        else:
            return {'status': 'error', 'message': f'Unknown command: {command}'}
    
    def _handle_vote_request(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """Handle vote request from candidate"""
        candidate_id = request.get('candidate_id')
        candidate_term = request.get('term')
        
        with self.state_lock:
            # Grant vote if we haven't voted in this term
            if candidate_term > self.term:
                self.term = candidate_term
                self.voted_for = None
            
            if self.voted_for is None or self.voted_for == candidate_id:
                self.voted_for = candidate_id
                print(f"[Node {self.node_id}] Voted for candidate {candidate_id} in term {candidate_term}")
                return {'status': 'vote_granted', 'term': self.term}
            else:
                return {'status': 'vote_denied', 'term': self.term}
    
    def _handle_heartbeat(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """Handle heartbeat from primary"""
        leader_id = request.get('leader_id')
        leader_term = request.get('term')
        leader_address = request.get('leader_address')
        
        with self.state_lock:
            if leader_term >= self.term:
                self.term = leader_term
                self.is_primary = False
                self.primary_id = leader_id
                self.primary_address = leader_address
                self.last_heartbeat = time.time()
                self.voted_for = None
                return {'status': 'ok', 'term': self.term}
            else:
                return {'status': 'rejected', 'term': self.term}
    
    def _handle_replication(self, request: Dict[str, Any]) -> Dict[str, Any]:
        """Handle replication request from primary"""
        op = request.get('op')
        
        if op == 'set':
            key = request.get('key')
            value = request.get('value')
            self.store.set(key, value)
        elif op == 'delete':
            key = request.get('key')
            self.store.delete(key)
        elif op == 'bulk_set':
            items = request.get('items')
            self.store.bulk_set(items)
        
        return {'status': 'ok'}
    
    def _handle_get_status(self) -> Dict[str, Any]:
        """Handle status request"""
        with self.state_lock:
            return {
                'status': 'ok',
                'node_id': self.node_id,
                'is_primary': self.is_primary,
                'primary_id': self.primary_id,
                'term': self.term
            }
    
    def _election_timer(self) -> None:
        """Monitor heartbeats and start election if needed"""
        while self.running:
            time.sleep(1.0)
            
            with self.state_lock:
                if self.is_primary:
                    continue
                
                # Check if we've missed heartbeat
                time_since_heartbeat = time.time() - self.last_heartbeat
                if time_since_heartbeat > self.election_timeout:
                    print(f"[Node {self.node_id}] Election timeout! Starting election...")
                    self._start_election()
    
    def _start_election(self) -> None:
        """Start leader election"""
        with self.state_lock:
            self.term += 1
            self.voted_for = self.node_id
            votes = 1  # Vote for self
            
            print(f"[Node {self.node_id}] Starting election for term {self.term}")
            
            # Request votes from peers
            vote_request = {
                'command': 'request_vote',
                'candidate_id': self.node_id,
                'term': self.term
            }
            
            for peer_host, peer_port in self.peer_addresses:
                try:
                    response = self._send_to_peer(peer_host, peer_port, vote_request)
                    if response and response.get('status') == 'vote_granted':
                        votes += 1
                except Exception:
                    pass
            
            # Check if we won the election (majority)
            total_nodes = len(self.peer_addresses) + 1
            if votes > total_nodes // 2:
                print(f"[Node {self.node_id}] WON election with {votes}/{total_nodes} votes")
                self.is_primary = True
                self.primary_id = self.node_id
                self.primary_address = (self.host, self.port)
                self.last_heartbeat = time.time()
            else:
                print(f"[Node {self.node_id}] LOST election with {votes}/{total_nodes} votes")
                self.last_heartbeat = time.time()  # Reset timeout
    
    def _heartbeat_sender(self) -> None:
        """Send heartbeats to peers if primary"""
        while self.running:
            time.sleep(1.0)
            
            with self.state_lock:
                if not self.is_primary:
                    continue
                
                # Send heartbeat to all peers
                heartbeat = {
                    'command': 'heartbeat',
                    'leader_id': self.node_id,
                    'term': self.term,
                    'leader_address': (self.host, self.port)
                }
                
                for peer_host, peer_port in self.peer_addresses:
                    try:
                        self._send_to_peer(peer_host, peer_port, heartbeat)
                    except Exception:
                        pass
    
    def _replicate_to_secondaries(self, replication_request: Dict[str, Any]) -> None:
        """Replicate operation to secondary nodes"""
        for peer_host, peer_port in self.peer_addresses:
            try:
                self._send_to_peer(peer_host, peer_port, replication_request)
            except Exception:
                pass  # Best-effort replication
    
    def _send_to_peer(self, host: str, port: int, request: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """Send request to peer and get response"""
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(2.0)
            sock.connect((host, port))
            
            request_data = json.dumps(request) + '\n'
            sock.sendall(request_data.encode('utf-8'))
            
            buffer = b""
            while b'\n' not in buffer:
                chunk = sock.recv(4096)
                if not chunk:
                    break
                buffer += chunk
            
            if b'\n' in buffer:
                response_data, _ = buffer.split(b'\n', 1)
                response = json.loads(response_data.decode('utf-8'))
                sock.close()
                return response
            
            sock.close()
            return None
            
        except Exception:
            return None
    
    def stop(self) -> None:
        """Stop the node"""
        print(f"[Node {self.node_id}] Stopping...")
        self.running = False
        
        if self.server_socket:
            self.server_socket.close()
        
        # Checkpoint data
        self.store.checkpoint()
        
        print(f"[Node {self.node_id}] Stopped")


def main():
    """Start a cluster node"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Replicated KV Store Node')
    parser.add_argument('--node-id', type=int, required=True, help='Node ID (0, 1, or 2)')
    parser.add_argument('--host', default='127.0.0.1', help='Host to bind to')
    parser.add_argument('--port', type=int, required=True, help='Port to bind to')
    parser.add_argument('--peers', required=True, help='Peer addresses (host:port,host:port)')
    parser.add_argument('--data-dir', default='./cluster_data', help='Data directory')
    parser.add_argument('--debug', action='store_true', help='Enable debug mode')
    
    args = parser.parse_args()
    
    # Parse peer addresses
    peer_addresses = []
    for peer in args.peers.split(','):
        host, port = peer.split(':')
        peer_addresses.append((host, int(port)))
    
    node = ReplicaNode(
        node_id=args.node_id,
        host=args.host,
        port=args.port,
        peer_addresses=peer_addresses,
        data_dir=args.data_dir,
        debug_mode=args.debug
    )
    
    try:
        node.start()
        
        # Keep running
        while True:
            time.sleep(1)
    
    except KeyboardInterrupt:
        node.stop()


if __name__ == '__main__':
    main()
