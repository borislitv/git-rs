#!/usr/bin/env python3
"""Synthetic, owned loopback PG/S3: scheduled warming, durable restart and exact reads."""
import os
import re
import signal
from pathlib import Path
from uuid import uuid4

from warm_repository_runtime import BORDER, HOT, Repository
from warm_reconcile_runtime import BRANCH, eventually, fixture_parser, http, require, run

EDGE = 'blame-transition-v1'
INDEX = 'blame-lineage-v1'


class Adaptive(Repository):
    def groups(self, port, tip, path, lines=None):
        client = Path(self.cli).with_name('git-rblame')
        require(client.is_file(), 'build the sibling git-rblame client')
        env = dict(self.base, PATH=os.pathsep.join((str(Path(self.git).parent), str(client.parent), os.defpath)))
        args = ['--line-porcelain', *(['-L', lines] if lines else []), tip, '--', os.fsdecode(path)]
        expected = self.native('blame', '--root', '--diff-algorithm=myers', '--no-textconv', *args)
        got = run([self.git, '-C', self.checkout, '-c', 'rblame.anonymous=true', '-c',
                   f'rblame.url=http://127.0.0.1:{port}{self.path_prefix}', 'rblame', '--require-server', *args],
                  env, 'strict remote group projection')
        require(got == expected, 'indexed group selection differs from native blame')

    def migration(self):
        # A previous installation has the discovery view and binding, but
        # no dispatch functions. Only operate on the marked synthetic fixture.
        before = self.source_state()
        self.admin('DROP FUNCTION git_rs.warm_pending(),git_rs.warm_claim(uuid),'
                   'git_rs.warm_renew(uuid,uuid),git_rs.warm_finish(uuid,uuid,integer);'
                   'DROP VIEW git_rs.warm_due; DROP TABLE git_rs.warm_progress;')
        if hasattr(self, 'baseline'):
            self.admin(self.baseline)
        init = [self.cli, 'init-source', self.login, self.slug, 'alice']
        run(init, self.source, 'explicit upgrade required', failure=b'migrate')
        for _ in range(2):
            run([self.cli, 'migrate'], self.source, 'upgrade populated v2')
            run(init, self.source, 'bind dedicated login')
        require(before == self.source_state(), 'migration changed source')
        require(self.sql(self.reader, "SELECT NOT has_table_privilege('git_rs.warm_progress',"
                         "'SELECT,INSERT,UPDATE,DELETE')") == 't', 'worker has direct queue access')

    def queue(self):
        check = lambda query: self.sql(self.reader, query)
        a, b = uuid4(), uuid4()
        claim = lambda token: check(f"SELECT git_rs.warm_claim('{token}')")
        require(claim(a) == self.repo and not claim(b), 'duplicate delivery')
        require(check(f"SELECT git_rs.warm_renew('{self.repo}','{a}')") == 't', 'live claim not renewed')
        self.expire()
        require(claim(b) == self.repo, 'expired claim not reassigned')
        require(check(f"SELECT git_rs.warm_renew('{self.repo}','{a}'),git_rs.warm_finish('{self.repo}','{a}',1)")
                == 'f|f', 'stale worker acknowledged replacement claim')
        require(check(f"SELECT git_rs.warm_finish('{self.repo}','{b}',3600)") == 't', 'acknowledgment')
        self.admin(f"BEGIN; UPDATE git_rs.repositories SET generation=generation+1 WHERE id='{self.repo}'; ROLLBACK;")
        require(not claim(a), 'rolled back generation delivered')
        self.grant('alice', 'none')
        require(not claim(a), 'revoked repository delivered')
        self.grant('alice', 'reader')
        require(check('SELECT git_rs.warm_pending()') == 't', 'rolled-forward generation missing')

    def expire(self):
        # Simulate the passage of the scheduling TTL after a worker exits.
        self.admin(f"UPDATE git_rs.warm_progress SET lease_until='-infinity' "
                   f"WHERE worker='{self.login}' AND repo_id='{self.repo}'")

    def consumers(self, push, base):
        # Two replicas use the same explicitly bound application login. The
        # dedicated fixture's object-store policy covers only its first prefix.
        run([self.cli, 'init-source', '--use-app-credentials', '*', 'bob'], self.source, 'scope discovery')
        repos = []
        for slug in ['schedule/one', 'schedule/two']:
            run([self.cli, 'create', slug, 'writer'], self.source, 'create peer')
            self.native('push', '--quiet', f'http://127.0.0.1:{push}/{slug}.git', f'{base}:{BRANCH}')
            run([self.cli, 'grant', slug, 'writer', 'bob', 'reader', 'refs/'], self.writer, 'reader grant')
            repos.append(self.admin(f"SELECT id FROM git_rs.repositories WHERE slug='{slug}'"))
        self.warmer = dict(self.foreground, GIT_RS_WARM_MEMORY_LIMIT_BYTES=str(4 << 30),
                           GIT_RS_WARM_CPU_LIMIT_MILLI='1000', GIT_RS_WARM_SEGMENT_EDGES='64',
                           GIT_RS_WARM_QUANTUM_PAUSE_MS='70', GIT_RS_DEBUG_TIMINGS='1')
        with self.worker('one.log') as a, self.worker('two.log') as b:
            def claimed():
                require(a.poll() is None and b.poll() is None, 'consumer exited')
                return self.admin('SELECT count(DISTINCT claim) FROM git_rs.warm_progress '
                                  'WHERE worker=session_user AND claim IS NOT NULL AND lease_until>now()') == '2'
            eventually(claimed, 'two consumers did not each claim a repository', seconds=45)
            eventually(lambda: all(set(self.artifacts(base, INDEX, repo)) == set(HOT) for repo in repos),
                       'work lost across consumers', seconds=180)
            for name in ('one.log', 'two.log'):
                log = self.directory / name
                eventually(lambda: 'selected=2 failures=0' in log.read_text(), 'missing consumer completion')
                text = log.read_text()
                require(text.count('warm_dense_pack loaded_bytes=') == 1, 'pack not reused between quanta')
                require(re.search(r'lineage_decoder hits=[1-9]', text), 'shared verified decoder never hit')
        self.drain()
        print('Two consumers, independent claims, one dense read per repository and shared decoder hits passed')

    def exercise(self):
        self.foreground.update(GIT_RS_CACHE_PERSISTENT='1', GIT_RS_BLAME_RESOURCE_PROFILE='large-v1')
        self.warmer.update(GIT_RS_CACHE_PERSISTENT='1', GIT_RS_WARM_MEMORY_LIMIT_BYTES=str(4 << 30),
                           GIT_RS_WARM_CPU_LIMIT_MILLI='2000', GIT_RS_WARM_SEGMENT_EDGES='12',
                           GIT_RS_DEBUG_TIMINGS='1', GIT_RS_WARM_QUANTUM_PAUSE_MS='1000')
        self.setup()
        self.history()
        base = self.native('rev-parse', 'HEAD').decode().strip()
        with self.service('receive', self.receive_args(), dict(self.writer, GIT_RS_OPERATION_SECONDS='120')) as (_, push):
            remote = f'http://127.0.0.1:{push}{self.path_prefix}'
            self.native('push', '--quiet', remote, f'HEAD:{BRANCH}')
            self.migration()
            self.queue()
            print('Populated v2 migration twice, stale claim fencing, rollback and ACL passed', flush=True)
            with self.worker('interrupted.log') as child:
                def saved():
                    require(child.poll() is None, 'worker exited early')
                    return re.search(r'lineage_quantum .* fresh=([1-9][0-9]*) ',
                                     (self.directory / 'interrupted.log').read_text())
                match = eventually(saved, 'first batch not confirmed', seconds=90)
                child.send_signal(signal.SIGKILL)
                child.wait(timeout=10)
            self.drain()
            old = self.artifacts(base, EDGE)
            require(old and not self.artifacts(base, INDEX), 'interruption must precede completion')
            self.expire()
            self.warmer.pop('GIT_RS_WARM_QUANTUM_PAUSE_MS')
            with self.worker() as live:
                def ready():
                    require(live.poll() is None, 'replacement worker exited')
                    return self.pass_logged('commits=1001 heads=1 selected=2 failures=0')
                eventually(ready, 'resumed worker failed', seconds=180)
                restored = re.search(r'lineage_ready fresh=(\d+) reused=(\d+)', (self.directory / 'warmer.log').read_text())
                require(restored and int(restored[2]) >= int(match[1]) and sum(map(int, restored.groups())) == 1001,
                        'restart lost confirmed work')
                require(old.items() <= self.artifacts(base, EDGE).items(), 'restart replaced confirmed blocks')
                roots = self.artifacts(base, INDEX)
                require(set(roots) == set(HOT) and BORDER not in roots, '1000/1001 threshold')
                eventually(lambda: self.pass_logged('selected=2 failures=0 census_new=0'), 'stable census', seconds=30)
                with self.service('observer', self.observer_args(seconds=90), self.foreground) as (metrics, port):
                    self.parity(port, base, HOT)
                    with (self.checkout / os.fsdecode(HOT[0])).open('ab') as changed:
                        changed.write(b'new line\nnon-terminated')
                    self.native('commit', '-qam', 'change one path')
                    tip = self.native('rev-parse', 'HEAD').decode().strip()
                    self.native('push', '--quiet', remote, f'HEAD:{BRANCH}')
                    eventually(lambda: self.pass_logged('commits=1002 heads=1 selected=2 failures=0 census_new=1'),
                               'fast-forward not delivered', seconds=60)
                    require(self.pass_logged('lineage_ready fresh=1 reused=1001 '), 'unnecessary recomputation')
                    delta = re.findall(r'lineage_ready fresh=1 reused=1001 index_bytes=(\d+)',
                                       (self.directory / 'warmer.log').read_text())
                    require(len(delta) == 2 and max(map(int, delta)) < 1024, 'full history copied to new tip')
                    require(self.artifacts(base, INDEX) == roots, 'historical version replaced')
                    self.parity(port, tip, HOT)
                    self.parity(port, base, HOT)
                    observed = http(metrics, '/metrics')[1]
                    require(b'git_rs_fixture_body_hits_total 6\n' in observed and
                            b'git_rs_fixture_work_completions{kind="foreground"} 0\n' in observed, 'cold fallback')
                    self.groups(port, base, HOT[1])
                    self.groups(port, tip, HOT[0])
                    self.groups(port, tip, HOT[0], '2,3')
                    self.groups(port, tip, HOT[0], '4,4')
                    observed = http(metrics, '/metrics')[1]
                    require(b'git_rs_fixture_body_hits_total 10\n' in observed and
                            b'git_rs_fixture_work_completions{kind="foreground"} 0\n' in observed, 'group fallback')
                    require(b'git_rs_blame_group_reuses_total 2\n' in observed,
                            'distinct ranges should share one verified projection')
                    self.groups(port, tip, HOT[0], '1,1')
                    self.groups(port, tip, HOT[0])
                    self.groups(port, base, HOT[1], '2,2')
                    require(b'git_rs_blame_group_reuses_total 5\n' in http(metrics, '/metrics')[1],
                            'historical and current projections should coexist')
                    self.grant('alice', 'none')
                    require(http(port, f'{self.path_prefix}/blame/{tip}?path=hot')[0] != 200, 'revoked result served')
            self.drain()
            self.consumers(push, base)
        print('Passed adaptive restart, threshold, push, old/new native parity and ACL')


if __name__ == '__main__':
    args = fixture_parser(__doc__).parse_args()
    args.cache_placement = 'all-pg'
    args.root_repository = False
    Adaptive(args).exercise()
