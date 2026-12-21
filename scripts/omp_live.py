"""One on-demand RPC process per live job. Local clients exchange JSONL over AF_UNIX."""
from __future__ import annotations

import asyncio
import fcntl
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time

from omp_run import message_text

SOCKET = 'worker.sock'
LIMIT = 2 ** 21
PARENT_TOOL = {
    'name': 'parent_message', 'label': 'Message parent', 'loadMode': 'essential',
    'description': 'Send concise progress to the delegating agent, or ask a blocking question and wait for its answer.',
    'parameters': {'type': 'object', 'properties': {
        'kind': {'type': 'string', 'enum': ['progress', 'question']},
        'message': {'type': 'string'}}, 'required': ['kind', 'message'], 'additionalProperties': False},
}
CONTRACT = ('You are a delegated worker. Stay in the assigned workspace. Do not commit, push, or '
            'rewrite history unless requested. For coding tasks verify changes and report files, '
            'checks and unresolved issues. Use parent_message for important progress or a blocking '
            'question when available. Do not wait for more assignments after answering.')


def encode(data):
    return (json.dumps(data, ensure_ascii=False) + '\n').encode()


def save(path, data):
    tmp = path.with_suffix('.tmp')
    tmp.write_bytes(encode(data))
    tmp.replace(path)


def is_online(jd):
    # Inherited by the supervisor, not by omp. A crash releases it automatically.
    with (jd / 'worker.lock').open('a') as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False


def snapshot(jd):
    state = jd / 'state.json'
    data = json.loads(state.read_bytes()) if state.exists() else {'job': jd.name, 'turn': 0, 'status': 'new'}
    data['online'] = is_online(jd)
    if not data['online'] and data['status'] in ('running', 'question', 'aborting'):
        data.update(status='error', error='worker exited before completion; inspect worker.log')
    return data


def launch():
    # Bind before returning to the caller. Even simultaneous cold sends share one listener.
    with open('worker.lock', 'a') as lock, socket.socket(socket.AF_UNIX) as sock, open('worker.log', 'ab') as log:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        Path(SOCKET).unlink(missing_ok=True)
        sock.bind(SOCKET)
        sock.listen()
        subprocess.Popen([sys.executable, str(Path(__file__).resolve()), str(sock.fileno()), str(lock.fileno())],
                         stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
                         pass_fds=(sock.fileno(), lock.fileno()))


def output(data):
    print(json.dumps(data, ensure_ascii=False), flush=True)
    return 1 if data['status'] in ('error', 'aborted', 'timeout') else 0


def client(jd, args, text):
    cmd = args.cmd
    if cmd == 'status':
        print(json.dumps(snapshot(jd), ensure_ascii=False))
        return 0
    # Short relative socket names also work with long checkout/cache paths.
    os.chdir(jd)
    current = snapshot(jd)
    turn = getattr(args, 'turn', None) or current['turn']
    request = encode({'cmd': cmd, 'text': text, 'turn': turn, 'stream': getattr(args, 'stream', False)})
    if len(request) >= LIMIT:
        raise SystemExit('message too large; hand off a file path instead')
    if cmd == 'wait' and Path(f'{turn}.json').exists():
        return output(json.loads(Path(f'{turn}.json').read_bytes()))
    if current['online'] and not Path(SOCKET).exists() and cmd in ('spawn', 'send', 'follow-up', 'park'):
        # The retiring worker has stopped accepting requests but is flushing the session.
        with open('worker.lock', 'a') as lock:
            fcntl.flock(lock, fcntl.LOCK_SH)
        current = snapshot(jd)
    if not current['online']:
        if cmd in ('spawn', 'send', 'follow-up'):
            launch()
        elif cmd == 'park':
            return output({'job': jd.name, 'status': 'parked', 'turn': turn})
        elif cmd == 'wait' and turn == current['turn'] and turn:
            return output(current)
        else:
            return output({'job': jd.name, 'status': 'error', 'error': 'no active worker or unknown turn'})
    timeout = args.timeout if cmd == 'wait' else 15
    try:
        with socket.socket(socket.AF_UNIX) as sock:
            sock.settimeout(timeout)
            sock.connect(SOCKET)
            sock.sendall(request)
            deadline = time.monotonic() + timeout if timeout else None
            with sock.makefile('rb') as stream:
                while True:
                    if deadline:
                        left = deadline - time.monotonic()
                        if left <= 0:
                            raise socket.timeout()
                        sock.settimeout(left)
                    line = stream.readline()
                    if not line:
                        break
                    data = json.loads(line)
                    if data['status'] != 'progress':
                        return output(data)
                    print(data['text'], file=sys.stderr, flush=True)
    except socket.timeout:
        output({'job': jd.name, 'status': 'timeout', 'turn': turn, 'error': 'caller timed out; check status'})
        return 124
    except (ConnectionError, FileNotFoundError):
        pass
    # A wait racing automatic parking can read the immutable result instead.
    if cmd == 'wait' and Path(f'{turn}.json').exists():
        return output(json.loads(Path(f'{turn}.json').read_bytes()))
    return output({'job': jd.name, 'status': 'error', 'error': 'worker disconnected; inspect worker.log'})


class Worker:
    def __init__(self):
        self.meta = json.loads(Path('meta.json').read_bytes())
        self.state = snapshot(Path.cwd())
        self.turn = self.state['turn']
        self.resume = self.turn > 0
        self.process = None
        self.pending = set()
        self.questions = {}
        self.waiters = {}
        self.submitted = asyncio.Event()
        self.stopping = asyncio.Event()
        self.closed = asyncio.Event()
        self.timer = None
        self.ready = False
        self.outbox = []
        self.error = None
        self.text = ''
        self.serial = 0
        self.busy = False
        self.aborting = False

    def record(self, status, **fields):
        self.state = {'job': self.meta['name'], 'turn': self.turn, 'status': status,
                      'workdir': self.meta['workdir'], **fields}
        save(Path('state.json'), self.state)

    def progress(self, text):
        with open('log.txt', 'a') as log:
            print(time.strftime('%H:%M:%S'), self.turn, text, file=log)
        for writer, stream in self.waiters.items():
            if stream and not writer.is_closing():
                writer.write(encode({'status': 'progress', 'text': text}))

    def deliver(self):
        for writer in self.waiters:
            if not writer.is_closing():
                writer.write(encode(self.state))
                writer.close()
        self.waiters.clear()

    def schedule(self, seconds, callback):
        if self.timer:
            self.timer.cancel()
        self.timer = asyncio.get_running_loop().call_later(seconds, callback)

    def idle(self):
        # A client holds the directory lock until its submission is acknowledged.
        fd = os.open('.', os.O_RDONLY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(fd)
            self.schedule(0.1, self.idle)
            return
        try:
            Path(SOCKET).unlink(missing_ok=True)
            self.stopping.set()
        finally:
            os.close(fd)

    def expire(self):
        self.finish('timeout', 'worker turn exceeded its wall timeout')
        self.stopping.set()

    def finish(self, status, error=None):
        self.busy = False
        self.aborting = False
        self.questions.clear()
        self.pending.clear()
        self.record(status, text=self.text if status == 'completed' else '', error=error)
        save(Path(f'{self.turn}.json'), self.state)
        self.deliver()
        self.schedule(self.meta['idle_timeout'], self.idle)

    def send(self, frame):
        if self.ready:
            self.process.stdin.write(encode(frame))
        else:
            self.outbox.append(frame)

    def submit(self, text, behavior):
        if not self.busy:
            self.turn += 1
            self.busy = True
            self.text = ''
            self.error = None
            self.record('running')
            self.schedule(self.meta['timeout'], self.expire)
        self.serial += 1
        rid = f'p{self.serial}'
        self.pending.add(rid)
        self.submitted.set()
        self.send({'id': rid, 'type': 'prompt', 'message': text, 'streamingBehavior': behavior})
        return {'job': self.meta['name'], 'turn': self.turn, 'status': 'submitted', 'request': rid}

    def respond(self, rid, text):
        self.send({'type': 'host_tool_result', 'id': rid,
                   'result': {'content': [{'type': 'text', 'text': text}]}})

    def question_state(self):
        if self.questions:
            self.record('question', text=next(iter(self.questions.values())))
            self.deliver()
        else:
            self.record('running')

    async def handle(self, reader, writer):
        try:
            req = json.loads(await asyncio.wait_for(reader.readline(), 10))
            cmd = req['cmd']
            if self.stopping.is_set():
                return
            if cmd == 'wait':
                turn = req['turn']
                if turn != self.turn:
                    result = Path(f'{int(turn)}.json')
                    if not result.exists():
                        raise ValueError('unknown turn')
                    writer.write(result.read_bytes())
                elif self.busy and not self.questions:
                    self.waiters[writer] = req['stream']
                    await reader.read(1)  # EOF removes timed-out or cancelled subscribers
                else:
                    writer.write(encode(self.state))
            elif cmd == 'park':
                if self.busy:
                    raise ValueError('worker is busy; wait or abort before parking')
                self.stopping.set()
                await self.closed.wait()
                writer.write(encode({'status': 'parked', 'job': self.meta['name'], 'turn': self.turn}))
            elif cmd == 'abort':
                if self.busy and not self.aborting:
                    self.aborting = True
                    self.questions.clear()
                    self.record('aborting')
                    self.send({'id': 'cancel', 'type': 'abort_and_restore_queue'})
                writer.write(encode({'status': 'aborting' if self.busy else 'idle', 'turn': self.turn}))
            elif self.aborting:
                raise ValueError('abort still pending; wait before sending')
            elif cmd == 'reply':
                if not self.questions:
                    raise ValueError('no unanswered question')
                rid = next(iter(self.questions))
                self.questions.pop(rid)
                self.respond(rid, req['text'])
                self.question_state()
                writer.write(encode(self.state))
            else:
                if self.questions and cmd == 'send':
                    raise ValueError('answer the pending question with reply')
                writer.write(encode(self.submit(req['text'], 'followUp' if cmd == 'follow-up' else 'steer')))
        except (ValueError, asyncio.TimeoutError) as exc:
            writer.write(encode({'status': 'error', 'error': str(exc)}))
        finally:
            self.waiters.pop(writer, None)
            writer.close()

    def event(self, frame):
        kind, rid = frame['type'], frame.get('id')
        if kind == 'ready':
            self.ready = True
            self.send({'type': 'set_event_filter', 'id': 'filter',
                       'events': ['message_end', 'agent_start', 'tool_execution_start', 'notice']})
            self.send({'type': 'set_host_tools', 'id': 'mailbox', 'tools': [PARENT_TOOL]})
            for request in self.outbox:
                self.send(request)
            self.outbox.clear()
        elif kind == 'notice' and frame.get('level') == 'error':
            self.error = frame['message']
        elif kind == 'host_tool_call':
            args = frame['arguments']
            self.progress(args['message'])
            if self.aborting:
                self.respond(rid, 'Parent cancelled this task.')
            elif args['kind'] == 'question':
                self.questions[rid] = args['message']
                self.question_state()
            else:
                self.respond(rid, 'Progress delivered to parent mailbox.')
        elif kind == 'host_tool_cancel':
            if self.questions.pop(frame['targetId'], None) and not self.aborting:
                self.question_state()
        elif kind == 'tool_execution_start':
            self.progress('tool: ' + frame['toolName'])
        elif kind == 'agent_start':
            self.text = ''
        elif kind == 'message_end' and frame['message'].get('role') == 'assistant':
            self.text = message_text(frame['message'])
        elif kind == 'command_output':
            self.text = frame.get('text', '')
        elif kind == 'response':
            if not frame['success']:
                self.error = frame['error']
                if rid not in self.pending:
                    raise RuntimeError(self.error)
            if rid == 'cancel':
                self.finish('aborted')
            elif rid in self.pending and (not frame['success'] or (frame.get('data') or {}).get('agentInvoked') is False):
                self.pending.remove(rid)
                self.settle()
        elif kind == 'prompt_result' and rid in self.pending:
            self.pending.remove(rid)
            if frame['status'] != 'completed':
                self.error = frame.get('error') or frame['status']
            if frame.get('sessionSettled'):
                self.settle()
        elif kind == 'session_settled':
            self.settle()

    def settle(self):
        if self.busy and not self.pending and not self.aborting:
            status = 'error' if self.error else 'completed'
            self.finish('aborted' if self.error == 'aborted' else status, self.error)

    async def pump(self):
        meta = self.meta
        await self.submitted.wait()
        args = ['omp', '--mode', 'rpc', '--no-ui', '--cwd', meta['workdir'],
                '--session-dir', str(Path.cwd() / 'session'),
                '--resume' if self.resume else '--session-id', meta['session_id'],
                '--append-system-prompt', CONTRACT]
        for flag in ('model', 'thinking', 'tools', 'max_cost', 'approval_mode'):
            if meta.get(flag):
                args.extend(['--' + flag.replace('_', '-'), meta[flag]])
        for key in ('no_lsp', 'no_tools'):
            if meta[key]:
                args.append('--' + key.replace('_', '-'))
        for path in meta['add_dirs']:
            args.extend(['--add-dir', path])
        self.process = await asyncio.create_subprocess_exec(*args, *meta['extra'], stdin=asyncio.subprocess.PIPE,
                                                           stdout=asyncio.subprocess.PIPE, limit=LIMIT)
        async for line in self.process.stdout:
            if not self.stopping.is_set():
                self.event(json.loads(line))
                await self.process.stdin.drain()
        if not self.stopping.is_set():
            raise RuntimeError(self.error or 'omp closed stdout; inspect worker.log')

    async def run(self, listener):
        server = await asyncio.start_unix_server(self.handle, sock=listener, limit=LIMIT)
        self.schedule(30, self.idle)
        pump = asyncio.create_task(self.pump())
        pump.add_done_callback(lambda _: self.stopping.set())
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self.stopping.set)
        await self.stopping.wait()
        server.close()
        Path(SOCKET).unlink(missing_ok=True)
        if self.busy:
            error = pump.exception() if pump.done() else 'worker stopped'
            self.finish('error', str(error))
        if self.timer:
            self.timer.cancel()
        if self.process:
            self.process.stdin.close()
            try:
                await asyncio.wait_for(self.process.wait(), 3)
            except asyncio.TimeoutError:
                self.process.kill()
                await self.process.wait()
        os.close(int(sys.argv[2]))  # now safe to resume the persisted session
        self.closed.set()
        await asyncio.sleep(0)  # flush the explicit park receipt before loop shutdown
        if pump.done() and pump.exception():
            raise pump.exception()


if __name__ == '__main__':
    asyncio.run(Worker().run(socket.socket(fileno=int(sys.argv[1]))))
