import zmq
import threading
import json
import time
import sys
from dataclasses import dataclass, asdict
from typing import List, Dict, Any

@dataclass
class Token:
    LN: List[int]           # LN[j] = last request number completed for process j
    Q: List[int]            # Queue of process indices waiting for token
    data: Dict[str, Any]    # Shared monitor data

class DistributedMonitor:
    def __init__(self, process_id: str, process_list: List[str], 
                 unicast_port: int, broadcast_port: int, peers_ports_config: Dict):
        self.process_id = process_id
        self.process_list = process_list
        self.num_of_processes = len(process_list)
        self.my_index = process_list.index(process_id)
        self.unicast_port = unicast_port
        self.broadcast_port = broadcast_port
        self.peers_ports_config = peers_ports_config
        self.context = zmq.Context()

        self.RN = [0] * self.num_of_processes  # RN[j] = request numbers received from process j
        self.token = None
        self.has_token = False
        self.in_critical_section = False
        self.running = True

        self.lock = threading.Lock()
        self.token_available = threading.Event()

        self._setup_sockets()

        self.token_handler_thread = threading.Thread(target=self._token_handler, daemon=True)
        self.request_handler_thread = threading.Thread(target=self._request_handler, daemon=True)
        self.token_handler_thread.start()
        self.request_handler_thread.start()

        print(f"Distributed Monitor {self.process_id} initialized!")
        
        # Create initial token if process with index 0
        self._create_initial_token()
        time.sleep(5)

    def _setup_sockets(self):
        """Setup ZMQ sockets for token passing and request broadcasting"""
        # Token communication - point-to-point (PUSH/PULL)
        self.token_receiver = self.context.socket(zmq.PULL)
        self.token_receiver.bind(f"tcp://*:{self.unicast_port}")

        self.token_senders = {}
        for peer_id, ports in self.peers_ports_config.items():
            sender = self.context.socket(zmq.PUSH)
            sender.connect(f"tcp://localhost:{ports['unicast']}")
            self.token_senders[peer_id] = sender

        # Request communication - broadcasts (PUB/SUB)
        self.request_publisher = self.context.socket(zmq.PUB)
        self.request_publisher.bind(f"tcp://*:{self.broadcast_port}")

        self.request_subscriber = self.context.socket(zmq.SUB)
        self.request_subscriber.setsockopt(zmq.SUBSCRIBE, b"")
        for peer_id, ports in self.peers_ports_config.items():
            self.request_subscriber.connect(f"tcp://localhost:{ports['broadcast']}")
        
        time.sleep(5)

    def _create_initial_token(self):
        """Create the initial token (only process with index 0)"""
        with self.lock:
            if self.has_token:
                return
            if self.my_index == 0:
                self.token = Token(
                    LN=[0] * self.num_of_processes,
                    Q=[],
                    data={}
                )
                self.has_token = True
                print(f"Monitor {self.process_id}: Created initial token")

    def _token_handler(self):
        """Background thread to handle incoming tokens"""
        while self.running:
            try:
                if self.token_receiver.poll(1000):
                    token_data = self.token_receiver.recv_json()
                    with self.lock:
                        self.token = Token(**token_data)
                        self.has_token = True
                        print(f"Monitor {self.process_id}: Received token")
                        self.token_available.set()
            except zmq.Again:
                continue
            except Exception as e:
                print(f"Monitor {self.process_id}: Token handler error: {e}")

    def _request_handler(self):
        """Background thread to handle token requests"""
        while self.running:
            try:
                if self.request_subscriber.poll(1000):
                    request_data = self.request_subscriber.recv_json()
                    self._handle_token_request(
                        request_data['process_index'],
                        request_data['request_number']
                    )
            except zmq.Again:
                continue
            except Exception as e:
                print(f"Monitor {self.process_id}: Request handler error: {e}")

    def _handle_token_request(self, requester_index: int, request_number: int):
        """Handle incoming token request (Suzuki-Kasami algorithm)"""
        with self.lock:
            self.RN[requester_index] = max(self.RN[requester_index], request_number)
            if (self.has_token and 
                not self.in_critical_section and 
                self.RN[requester_index] == self.token.LN[requester_index] + 1):
                    if requester_index not in self.token.Q:
                        self.token.Q.insert(0, requester_index)
                    self._pass_token()

    # ==================== MONITOR INTERFACE ====================

    def __enter__(self):
        """Enter the monitor (acquire mutual exclusion)"""
        self._request_token()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Exit the monitor (release mutual exclusion)"""
        self._release_token()

    def _request_token(self):
        """Request the token using Suzuki-Kasami algorithm"""
        with self.lock:
            if self.has_token and not self.in_critical_section:
                self.in_critical_section = True
                print(f"Monitor {self.process_id}: Already have token, entering CS")
                return
            elif self.has_token and self.in_critical_section:
                print(f"Monitor {self.process_id}: Already in critical section!")
                return
            
            self.RN[self.my_index] += 1
            request_number = self.RN[self.my_index]

        # Broadcast request to all processes
        request_msg = {
            'process_index': self.my_index,
            'request_number': request_number
        }
        self.request_publisher.send_json(request_msg)
        print(f"Monitor {self.process_id}: Waiting for token...")
        self.token_available.wait()
        self.token_available.clear()
        with self.lock:
            self.in_critical_section = True

    def _release_token(self):
        """Release token using Suzuki-Kasami algorithm"""
        with self.lock:
            if not self.has_token:
                print(f"Monitor {self.process_id}: Don't have token to release!")
                return
            self.in_critical_section = False

            self.token.LN[self.my_index] = self.RN[self.my_index]

            for index in range(self.num_of_processes):
                if index != self.my_index and index not in self.token.Q:
                    if self.RN[index] == self.token.LN[index] + 1:
                        self.token.Q.append(index)

            self._pass_token()

    def _pass_token(self):
        """Pass token to next process in queue"""
        if not self.token.Q: # Q is empty - keep token
            return
        
        next_index = self.token.Q.pop(0)
        next_process_id = self.process_list[next_index]
        
        print(f"Monitor {self.process_id}: Sending token to {next_process_id}")
        
        # Send token
        self.token_senders[next_process_id].send_json(asdict(self.token))
        self.has_token = False
        self.token = None

    # ==================== SHARED DATA ACCESS ====================

    def get_shared_data(self, key: str, default=None):
        """Get shared data from monitor"""
        with self.lock:
            if not self.has_token or not self.in_critical_section:
                raise RuntimeError(f"Monitor {self.process_id}: Must be inside monitor to access shared data")
            return self.token.data.get(key, default)

    def set_shared_data(self, key: str, value: Any):
        """Set shared data in monitor"""
        with self.lock:
            if not self.has_token or not self.in_critical_section:
                raise RuntimeError(f"Monitor {self.process_id}: Must be inside monitor to modify shared data")
            self.token.data[key] = value

    # ==================== CLEANUP ====================

    def cleanup(self):
        """Clean shutdown"""
        print(f"Monitor {self.process_id}: Cleaning up...")
        self.running = False
        
        self.token_receiver.close()
        for sender in self.token_senders.values():
            sender.close()
        self.request_publisher.close()
        self.request_subscriber.close()


def main():
    if len(sys.argv) != 2:
        print("process_id should be: A, B, or C")
        sys.exit(1)
    
    process_id = sys.argv[1]
    process_list = ['A', 'B', 'C']
    
    ports_config = {
        'A': {'unicast': 11001, 'broadcast': 11004},
        'B': {'unicast': 11002, 'broadcast': 11005}, 
        'C': {'unicast': 11003, 'broadcast': 11006}
    }
    
    my_ports = ports_config[process_id]
    peers_config = {}
    for pid in ports_config:
        if pid != process_id:
            peers_config[pid] = ports_config[pid]
        
    monitor = DistributedMonitor(
        process_id, 
        process_list,
        my_ports['unicast'],
        my_ports['broadcast'],
        peers_config
    )
    
    try:
        for round_num in range(5):
            print(f"\n{process_id}: ===== ROUND {round_num + 1} =====")
            with monitor:
                counter = monitor.get_shared_data('counter', 0)
                print(f"{process_id}: Read counter = {counter}")
                # Simulate work
                time.sleep(1)
                # Update shared data
                monitor.set_shared_data('counter', counter + 1)
                print(f"{process_id}: Updated counter to {counter + 1}")
            
            # Work outside monitor
            time.sleep(2)
        
        print(f"{process_id}: Finished all rounds")
        time.sleep(10)
        
    except KeyboardInterrupt:
        print(f"{process_id}: Interrupted")
    finally:
        monitor.cleanup()

if __name__ == "__main__":
    main()