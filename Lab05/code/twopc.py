"""Mo phong Two-Phase Commit qua TCP socket (thu vien chuan Python)."""
import json
import os
import socket
import socketserver
import threading


class Logger:
    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()

    def write(self, message):
        with self.lock:
            print(message, flush=True)
            with open(self.path, 'a', encoding='utf-8') as file:
                file.write(message + '\n')


class WriteAheadLog:
    """Ghi JSON line + fsync de luu tru truoc khi phan hoi mang."""
    def __init__(self, path):
        self.path = path
        self.lock = threading.Lock()
        os.makedirs(os.path.dirname(path), exist_ok=True)

    def append(self, record):
        line = json.dumps(record, ensure_ascii=False, separators=(',', ':'))
        with self.lock:
            with open(self.path, 'a', encoding='utf-8') as file:
                file.write(line + '\n')
                file.flush()
                os.fsync(file.fileno())

    def read_all(self):
        if not os.path.exists(self.path):
            return []
        with self.lock:
            with open(self.path, 'r', encoding='utf-8') as file:
                return [json.loads(x) for x in file if x.strip()]


def send_request(address, message, timeout=1.2):
    """Truyen mot JSON yeu cau va nhan mot JSON phan hoi qua TCP."""
    with socket.create_connection(address, timeout=timeout) as sock:
        sock.settimeout(timeout)
        sock.sendall((json.dumps(message) + '\n').encode('utf-8'))
        stream = sock.makefile('r', encoding='utf-8')
        response = stream.readline()
        if not response:
            raise ConnectionError('Server dong ket noi khong tra loi')
        return json.loads(response)


class JsonTCPHandler(socketserver.StreamRequestHandler):
    def handle(self):
        try:
            self.request.settimeout(4)
            line = self.rfile.readline(1024 * 1024)
            if not line:
                return
            request = json.loads(line.decode('utf-8'))
            response = self.server.processor.handle_request(request)
        except Exception as exc:
            response = {'ok': False, 'error': str(exc)}
        self.wfile.write((json.dumps(response, ensure_ascii=False) + '\n').encode('utf-8'))
        self.wfile.flush()


class ThreadedTCPServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True


class SocketNode:
    def __init__(self, processor):
        self.server = ThreadedTCPServer(('127.0.0.1', 0), JsonTCPHandler)
        self.server.processor = processor
        self.address = self.server.server_address
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def start(self):
        self.thread.start()
        return self

    def stop(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=2)


class Participant:
    def __init__(self, pid, wal_path, logger):
        self.pid = pid
        self.wal = WriteAheadLog(wal_path)
        self.logger = logger
        self.lock = threading.Lock()
        self.states = {}
        self.votes = {}
        self.final_decisions = {}
        self._load_wal()

    def _load_wal(self):
        for entry in self.wal.read_all():
            tx = str(entry['tx'])
            # A late vote or conflicting message in an older WAL cannot reopen a transaction.
            if tx in self.final_decisions:
                continue
            if entry['event'] == 'VOTE_COMMIT':
                self.states[tx] = 'READY'
                self.votes[tx] = 'VOTE_COMMIT'
            elif entry['event'] == 'VOTE_ABORT':
                self.states[tx] = 'ABORT'
                self.votes[tx] = 'VOTE_ABORT'
            elif entry['event'] == 'GLOBAL_COMMIT':
                self.states[tx] = 'COMMIT'
                self.final_decisions[tx] = 'GLOBAL_COMMIT'
            elif entry['event'] == 'GLOBAL_ABORT':
                self.states[tx] = 'ABORT'
                self.final_decisions[tx] = 'GLOBAL_ABORT'

    def handle_request(self, message):
        kind = message['type']
        tx = str(message['tx'])
        with self.lock:
            if kind == 'VOTE_REQUEST':
                if self.final_decisions.get(tx) == 'GLOBAL_ABORT':
                    return {'ok': True, 'vote': 'VOTE_ABORT'}
                if tx in self.votes:
                    return {'ok': True, 'vote': self.votes[tx]}
                conflict = (message.get('abort_node') == self.pid)
                vote = 'VOTE_ABORT' if conflict else 'VOTE_COMMIT'
                # WAL luu tru ben vung truoc khi tra phieu.
                self.wal.append({'tx': tx, 'event': vote})
                self.votes[tx] = vote
                self.states[tx] = 'ABORT' if conflict else 'READY'
                if conflict:
                    self.logger.write(f'[{self.pid}] Lock conflict! -> Log VOTE_ABORT -> Reply VOTE_ABORT')
                else:
                    self.logger.write(f'[{self.pid}] Log VOTE_COMMIT -> Reply VOTE_COMMIT (READY)')
                return {'ok': True, 'vote': vote}
            if kind in ('GLOBAL_COMMIT', 'GLOBAL_ABORT'):
                desired = 'COMMIT' if kind == 'GLOBAL_COMMIT' else 'ABORT'
                if self.final_decisions.get(tx) == kind:
                    self.logger.write(f'[{self.pid}] Already {desired} -> Reply ACK')
                    return {'ok': True, 'ack': True}
                if tx in self.final_decisions:
                    return {'ok': False, 'error': 'Conflicting final decision',
                            'decision': self.final_decisions[tx]}
                if desired == 'COMMIT' and self.votes.get(tx) != 'VOTE_COMMIT':
                    return {'ok': False, 'error': 'COMMIT without VOTE_COMMIT'}
                # WAL: quyet dinh duoc ghi ben vung truoc ACK.
                self.wal.append({'tx': tx, 'event': kind})
                self.states[tx] = desired
                self.final_decisions[tx] = kind
                if desired == 'ABORT':
                    self.logger.write(f'[{self.pid}] Recv GLOBAL_ABORT -> Rollback -> Log ABORT -> Reply ACK')
                else:
                    self.logger.write(f'[{self.pid}] Recv GLOBAL_COMMIT -> Log COMMIT -> Reply ACK')
                return {'ok': True, 'ack': True}
            return {'ok': False, 'error': 'Unknown message type'}

    def recover(self, coordinator_address):
        """Sau reboot, doc WAL va hoi quyet dinh neu dang READY."""
        with self.lock:
            waiting = [tx for tx, state in self.states.items() if state == 'READY']
        self.logger.write(f'[{self.pid}] REBOOT -> Read WAL -> READY transactions: {waiting}')
        for tx in waiting:
            try:
                reply = send_request(coordinator_address, {'type': 'STATUS', 'tx': tx})
            except (OSError, ValueError):
                self.logger.write(f'[{self.pid}] Coordinator unavailable for Tx {tx}, retry recovery later')
                continue
            decision = reply.get('decision')
            self.logger.write(f'[{self.pid}] Ask coordinator for Tx {tx} -> {decision}')
            if decision in ('GLOBAL_COMMIT', 'GLOBAL_ABORT'):
                self.handle_request({'type': decision, 'tx': tx})
            else:
                self.logger.write(f'[{self.pid}] Tx {tx} still READY (do not guess global decision)')


class Coordinator:
    def __init__(self, participant_addresses, wal_path, logger, crash_callback):
        self.participant_addresses = dict(participant_addresses)
        self.wal = WriteAheadLog(wal_path)
        self.logger = logger
        self.crash_callback = crash_callback
        self.lock = threading.RLock()
        self.decisions = {}
        for entry in self.wal.read_all():
            if entry['event'] in ('GLOBAL_COMMIT', 'GLOBAL_ABORT'):
                self.decisions.setdefault(str(entry['tx']), entry['event'])

    def set_participant_address(self, pid, address):
        with self.lock:
            self.participant_addresses[pid] = address

    def handle_request(self, message):
        if message['type'] == 'STATUS':
            with self.lock:
                return {'ok': True, 'decision': self.decisions.get(str(message['tx']), 'PENDING')}
        if message['type'] == 'BEGIN':
            with self.lock:
                return self.execute(str(message['tx']), message.get('abort_node'), message.get('crash_node'))
        return {'ok': False, 'error': 'Unknown message type'}

    def execute(self, tx, abort_node=None, crash_node=None):
        if tx in self.decisions:
            return {'ok': True, 'decision': self.decisions[tx], 'repeated': True}
        self.wal.append({'tx': tx, 'event': 'START_2PC'})
        self.logger.write(f'[COORD] Tx {tx} Started -> Log START_2PC')
        self.logger.write('[COORD] Multicast VOTE_REQUEST')
        votes = {}
        for pid, address in self.participant_addresses.items():
            try:
                reply = send_request(address, {'type': 'VOTE_REQUEST', 'tx': tx, 'abort_node': abort_node})
                votes[pid] = reply.get('vote', 'VOTE_ABORT')
            except (OSError, ValueError, TimeoutError):
                self.logger.write(f'[COORD] {pid} did not respond to VOTE_REQUEST -> Treat as ABORT')
                votes[pid] = 'VOTE_ABORT'
        if crash_node and all(v == 'VOTE_COMMIT' for v in votes.values()):
            self.crash_callback(crash_node)
        decision = 'GLOBAL_COMMIT' if all(v == 'VOTE_COMMIT' for v in votes.values()) else 'GLOBAL_ABORT'
        # WAL coordinator luu quyet dinh truoc khi gui.
        self.wal.append({'tx': tx, 'event': decision})
        self.decisions[tx] = decision
        if decision == 'GLOBAL_ABORT':
            self.logger.write('[COORD] Recv VOTE_ABORT -> Log GLOBAL_ABORT')
        else:
            self.logger.write('[COORD] All VOTE_COMMIT -> Log GLOBAL_COMMIT')
        self.logger.write(f'[COORD] Multicast {decision}')
        missing = []
        for pid, address in self.participant_addresses.items():
            try:
                response = send_request(address, {'type': decision, 'tx': tx})
                if not response.get('ack'):
                    missing.append(pid)
                    self.logger.write(f'[COORD] {pid} did not ACK: {response}')
            except (OSError, ValueError, TimeoutError) as exc:
                missing.append(pid)
                self.logger.write(f'[COORD] {pid} offline during decision -> ACK pending ({type(exc).__name__})')
        label = 'Committed' if decision == 'GLOBAL_COMMIT' else 'Aborted'
        self.logger.write(f'[SYSTEM] Tx {tx} {label}; pending ACK: {missing}')
        return {'ok': True, 'decision': decision, 'pending_ack': missing}
