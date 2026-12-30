"""Chay mot demo 2PC ngan gon: ABORT, COMMIT, reboot va WAL recovery."""
import datetime
import os
import sys
import time

from twopc import Coordinator, Logger, Participant, SocketNode, send_request


def main():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    stamp = datetime.datetime.now().strftime('%Y%m%d_%H%M%S_%f')
    log_dir = os.path.join(root, 'logs', f'run_{stamp}')
    os.makedirs(log_dir, exist_ok=True)
    logger = Logger(os.path.join(log_dir, 'console_trace.txt'))
    participants = {}
    servers = {}
    coordinator_server = None

    def crash_node(pid):
        logger.write(f'[SYSTEM] Inject crash: stop {pid} socket server (WAL kept on disk)')
        servers[pid].stop()
        del servers[pid]
        del participants[pid]

    try:
        logger.write('=== LAB 05 - TWO-PHASE COMMIT (TCP + WAL) ===')
        for pid in ('P1', 'P2', 'P3'):
            proc = Participant(pid, os.path.join(log_dir, f'{pid}.wal'), logger)
            participants[pid] = proc
            servers[pid] = SocketNode(proc).start()
            logger.write(f'[SYSTEM] {pid} socket listening on 127.0.0.1:{servers[pid].address[1]}')
        coord = Coordinator({pid: servers[pid].address for pid in servers},
                            os.path.join(log_dir, 'COORD.wal'), logger, crash_node)
        coordinator_server = SocketNode(coord).start()
        logger.write(f'[SYSTEM] COORD socket listening on 127.0.0.1:{coordinator_server.address[1]}')

        logger.write('\n--- CASE 1: P3 VOTE_ABORT => GLOBAL_ABORT ---')
        answer = send_request(coordinator_server.address,
                              {'type': 'BEGIN', 'tx': '101', 'abort_node': 'P3'}, timeout=8)
        assert answer['decision'] == 'GLOBAL_ABORT', answer

        logger.write('\n--- CASE 2: ALL VOTE_COMMIT => GLOBAL_COMMIT ---')
        answer = send_request(coordinator_server.address,
                              {'type': 'BEGIN', 'tx': '102'}, timeout=8)
        assert answer['decision'] == 'GLOBAL_COMMIT', answer

        logger.write('\n--- CASE 3: P2 CRASHES IN READY, REBOOTS & RECOVERS WAL ---')
        answer = send_request(coordinator_server.address,
                              {'type': 'BEGIN', 'tx': '103', 'crash_node': 'P2'}, timeout=8)
        assert answer['decision'] == 'GLOBAL_COMMIT', answer
        assert 'P2' in answer['pending_ack'], answer

        logger.write('[SYSTEM] Restart P2 using the same WAL file...')
        participants['P2'] = Participant('P2', os.path.join(log_dir, 'P2.wal'), logger)
        servers['P2'] = SocketNode(participants['P2']).start()
        coord.set_participant_address('P2', servers['P2'].address)
        time.sleep(0.1)
        participants['P2'].recover(coordinator_server.address)
        assert participants['P2'].states['103'] == 'COMMIT'
        logger.write('[SYSTEM] Tx 103 recovered: P2 reached COMMIT using stable WAL + coordinator decision')
        logger.write('\n--- CASE 4: DUPLICATE AND LATE DECISIONS ---')
        for tx, final, opposite in [('101', 'GLOBAL_ABORT', 'GLOBAL_COMMIT'),
                                     ('103', 'GLOBAL_COMMIT', 'GLOBAL_ABORT')]:
            duplicate = send_request(servers['P2'].address, {'type': final, 'tx': tx})
            late = send_request(servers['P2'].address, {'type': opposite, 'tx': tx})
            if not duplicate.get('ack') or late.get('ok') or late.get('decision') != final:
                raise RuntimeError(f'Unexpected final decision for Tx {tx}')
            logger.write(f'[P2] Tx {tx}: duplicate ACK, rejected {opposite}, kept {final}')
        logger.write('\n=== DEMO COMPLETED ===')
        logger.write('Saved demo trace and per-node WAL files to: ' + os.path.relpath(log_dir, root))
    finally:
        if coordinator_server:
            coordinator_server.stop()
        for server in list(servers.values()):
            server.stop()


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        print(f'[ERROR] {type(error).__name__}: {error}', flush=True)
        sys.exit(1)
