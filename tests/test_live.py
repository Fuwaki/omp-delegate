"""Exercise real CLI process boundaries with a controlled JSONL peer, no provider."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

CLI = Path(__file__).resolve().parents[1] / 'scripts' / 'omp_job.py'
PEER = r'''
import json, sys, os

def emit(kind, **fields):
    print(json.dumps(dict(type=kind, **fields)), flush=True)

flag = '--resume' if '--resume' in sys.argv else '--session-id'
session = sys.argv[sys.argv.index(flag)+1]
pending = []
emit('ready')
for line in sys.stdin:
    frame = json.loads(line)
    kind, rid = frame['type'], frame['id']
    if kind == 'host_tool_result':
        answer = frame['result']['content'][0]['text'] if rid == 'q1' else 'wrong question'
    else:
        emit('response', id=rid, command=kind, success=True)
        if kind == 'abort_and_restore_queue':
            for prompt in pending:
                emit('prompt_result', id=prompt, status='aborted', sessionSettled=False)
            pending.clear()
            emit('session_settled')
            continue
        if kind != 'prompt':
            continue
        pending.append(rid)
        msg = frame['message']
        if msg == 'hold':
            continue
        if msg == 'ask':
            emit('host_tool_call', id='q1', toolName='parent_message', arguments={'kind':'question','message':'Which path?'})
            continue
        if msg == 'fail':
            emit('prompt_result', id=rid, status='error', error={'message':'limit'}, sessionSettled=True)
            pending.clear()
            continue
        if msg == 'identity':
            answer = f'{os.getpid()} {session} {flag}'
        else:
            answer = frame['streamingBehavior'] + ':' + msg
    emit('message_end', message={'role':'assistant', 'content':answer})
    for prompt in pending:
        emit('prompt_result', id=prompt, status='completed', sessionSettled=False)
    pending.clear()
    emit('session_settled')
'''


class Live(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.env = dict(os.environ, PATH=f"{root}:{os.environ['PATH']}", OMP_JOBS=str(root / 'jobs'))
        exe = root / 'omp'
        exe.write_text(f'#!{sys.executable}\n' + PEER)
        exe.chmod(0o700)
        self.root = root

    def call(self, cmd, *args, code=0):
        p = subprocess.run([sys.executable, str(CLI), cmd, '--job', 'Worker', *args], cwd=self.root,
                           env=self.env, text=True, capture_output=True, timeout=6)
        self.assertEqual(p.returncode, code, p.stderr + p.stdout)
        return json.loads(p.stdout)

    def spawn(self, msg, idle='10'):
        receipt = self.call('spawn', '--idle-timeout', idle, '--timeout', '5', msg)
        self.addCleanup(self.stop)
        return receipt['turn']

    def stop(self):
        state = self.call('status')
        if state['online']:
            if state['status'] in ('running', 'question'):
                self.call('abort')
                self.call('wait', code=1)
            self.call('park')

    def test_steer_queue_wait_and_reuse(self):
        turn = self.spawn('hold')
        self.call('wait', '--timeout', '0.08', code=124)
        self.call('park', code=1)
        self.assertEqual(self.call('send', 'narrow')['turn'], turn)
        self.assertEqual(self.call('wait')['text'], 'steer:narrow')
        self.call('send', 'hold')
        self.call('follow-up', 'review')
        self.assertEqual(self.call('wait')['text'], 'followUp:review')
        self.assertEqual(self.call('wait', '--turn', str(turn))['text'], 'steer:narrow')

    def test_question_and_abort(self):
        self.spawn('ask')
        question = self.call('wait')
        self.assertEqual((question['status'], question['text']), ('question', 'Which path?'))
        self.call('reply', 'src/')
        self.assertEqual(self.call('wait')['text'], 'src/')
        self.call('send', 'hold')
        self.call('abort')
        self.assertEqual(self.call('wait', code=1)['status'], 'aborted')
        self.call('send', 'fail')
        self.assertEqual(self.call('wait', code=1)['error']['message'], 'limit')
        self.call('send', 'recovered')
        self.assertEqual(self.call('wait')['text'], 'steer:recovered')

    def test_warm_reuse_and_park(self):
        self.spawn('identity')
        original = self.call('wait')['text']
        self.call('send', 'identity')
        self.assertEqual(self.call('wait')['text'], original)
        self.call('park')
        self.assertFalse(self.call('status')['online'])
        self.assertRevived(original)

    def test_immediate_parking(self):
        self.spawn('identity', '0')
        self.assertRevived(self.call('wait')['text'])

    def assertRevived(self, original):
        old_pid, session, mode = original.split()
        self.assertEqual(mode, '--session-id')
        self.call('send', 'identity')
        pid, revived, mode = self.call('wait')['text'].split()
        self.assertNotEqual(pid, old_pid)
        self.assertEqual((session, '--resume'), (revived, mode))
