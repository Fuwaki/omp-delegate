import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parents[1] / 'scripts'
sys.path.insert(0, str(SCRIPTS))
from omp_run import FinalAnswer


class Answers(unittest.TestCase):
    def test_retry_and_compacted_end(self):
        answer = FinalAnswer()
        answer.observe({'type': 'message_end', 'message': {'role': 'assistant', 'content': 'attempt 1'}})
        answer.observe({'type': 'agent_end', 'yielded': False})
        self.assertFalse(answer.text)
        answer.observe({'type': 'auto_retry_start'})
        answer.observe({'type': 'message_end', 'message': {'role': 'assistant', 'content': 'answer'}})
        answer.observe({'type': 'agent_end', 'isTerminal': False, 'yielded': True})
        self.assertFalse(answer.text)
        answer.observe({'type': 'agent_end', 'messages': [], 'isTerminal': True})
        self.assertEqual(answer.text, 'answer')

    def test_no_fallback_to_progress(self):
        for reason in ('error', 'aborted', 'toolUse', 'length', 'stop'):
            answer = FinalAnswer()
            answer.observe({'type': 'message_end', 'message': {'role': 'assistant', 'content': 'preamble'}})
            self.assertFalse(answer.text)
            answer.observe({'type': 'agent_end', 'messages': [
                {'role': 'assistant', 'content': 'preamble'},
                {'role': 'assistant', 'content': 'partial' if reason != 'stop' else ' ', 'stopReason': reason}]})
            self.assertFalse(answer.text, reason)


class Cleanup(unittest.TestCase):
    def test_drop_never_discards_pending_work(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            jd = repo / 'jobs' / 'fix'
            jd.mkdir(parents=True)
            wt = jd / 'wt'
            env = dict(os.environ, OMP_JOBS=str(jd.parent), GIT_CONFIG_NOSYSTEM='1',
                       GIT_CONFIG_GLOBAL=os.devnull, GIT_AUTHOR_NAME='test', GIT_AUTHOR_EMAIL='test@example.org',
                       GIT_COMMITTER_NAME='test', GIT_COMMITTER_EMAIL='test@example.org')

            def git(*args, cwd=repo):
                return subprocess.check_output(['git', *args], cwd=cwd, env=env, stderr=subprocess.PIPE)

            def drop(*args):
                return subprocess.run([sys.executable, str(SCRIPTS / 'omp_job.py'), 'drop', '--job', 'fix', *args],
                                      env=env, capture_output=True, text=True)

            git('init', '-q')
            git('commit', '--allow-empty', '-qm', 'initial')
            git('worktree', 'add', '-b', 'omp/fix', str(wt))
            (jd / 'meta.json').write_text(json.dumps({'repo': str(repo), 'branch': 'omp/fix', 'workdir': str(wt)}))
            file = wt / 'untracked file'
            file.write_text('preserve me')
            self.assertIn('dirty', drop('--keep-branch').stderr)
            self.assertEqual(file.read_text(), 'preserve me')
            git('add', file.name, cwd=wt)
            git('commit', '-qm', 'pending work', cwd=wt)
            self.assertIn('not merged', drop().stderr)
            self.assertEqual(drop('--keep-branch').returncode, 0)
            self.assertEqual(git('show', 'omp/fix:untracked file'), b'preserve me')
