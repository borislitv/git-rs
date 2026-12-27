#!/usr/bin/env python3
"""Synthetic, owned loopback PG/S3: scheduled warming, durable restart and exact reads."""
import os
import re
import signal
from pathlib import Path
from time import monotonic
from uuid import uuid4

from warm_repository_runtime import BORDER, HOT, Repository
from warm_reconcile_runtime import BODY_KIND, BRANCH, MAP_KIND, SEED_KIND, eventually, fixture_parser, http, require, run

EDGE = 'blame-transition-v1'
INDEX = 'blame-lineage-v1'


class Adaptive(Repository):
    def groups(self, port, tip, path, lines=None):
        client = Path(self.cli).with_name('git-rblame')
        require(client.is_file(), 'build the sibling git-rblame client')
        git_dir = Path(self.git).parent
        require((git_dir / 'git').samefile(self.git), 'client must use the selected native Git')
        env = dict(self.base, PATH=os.pathsep.join((str(git_dir), os.defpath)), GIT_CONFIG_COUNT='2',
                   GIT_CONFIG_KEY_0='rblame.anonymous', GIT_CONFIG_VALUE_0='true',
                   GIT_CONFIG_KEY_1='rblame.url', GIT_CONFIG_VALUE_1=f'http://127.0.0.1:{port}{self.path_prefix}')
        args = ['--line-porcelain', *(['-L', lines] if lines else []), tip, '--', os.fsdecode(path)]
        expected = self.native('blame', '--root', '--diff-algorithm=myers', '--no-textconv', *args)
        got = run([client, '--require-server', *args], env, 'strict remote group projection', cwd=self.checkout)
        require(got == expected, 'indexed group selection differs from native blame')

    def migration(self):
        # A previous installation has the discovery view and binding, but
        # no dispatch functions. Only operate on the marked synthetic fixture.
        schema = 'SELECT version FROM git_rs.schema_version'
        require(self.admin(schema) == '3', 'expected a populated v3 source')
        before = self.source_state()
        lane = 'git_rs.warm_acquire_lane(uuid,text,bigint,bytea,bytea,bytea,uuid,integer,uuid,integer)'
        self.admin(f'DROP FUNCTION {lane},git_rs.warm_pending(),git_rs.warm_claim(uuid),'
                   'git_rs.warm_renew(uuid,uuid),git_rs.warm_finish(uuid,uuid,integer);'
                   'DROP VIEW git_rs.warm_live_scope,git_rs.warm_due; DROP TABLE git_rs.warm_progress;'
                   'ALTER TABLE git_rs.warm_reader_holds DROP COLUMN claim,DROP COLUMN delivery,'
                   'DROP COLUMN generation,DROP COLUMN storage_epoch,DROP COLUMN tip;')
        if hasattr(self, 'baseline'):
            self.admin(self.baseline)
        init = [self.cli, 'init-source', self.login, self.slug, 'alice']
        run(init, self.source, 'explicit upgrade required', failure=b'migrate')
        for _ in range(2):
            run([self.cli, 'migrate'], self.source, 'refresh populated v3 dispatch functions')
            require(self.admin(schema) == '3', 'refresh changed the source layout')
            run(init, self.source, 'bind dedicated login')
        require(before == self.source_state(), 'migration changed source')
        require(self.sql(self.reader, "SELECT NOT has_table_privilege('git_rs.warm_progress',"
                         "'SELECT,INSERT,UPDATE,DELETE')") == 't', 'worker has direct queue access')
        require(self.sql(self.reader, f"SELECT has_function_privilege('{lane}','EXECUTE')") == 't',
                'missing repository lane grant after upgrade')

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

    def short_span(self, remote):
        # The path is already hot on main. Four rewrites on an independent
        # branch leave one origin and an open continuation at the root.
        stream = bytearray()
        for n in range(5):
            subject = b'x' * (3 << 19) if 0 < n < 4 else b'edit'
            stream += (f'commit refs/heads/short\ncommitter Fixture <a@example.invalid> {946685900+n} +0000\n'
                       f'data {len(subject)}\n').encode() + subject + b'\n'
            stream += f'M 100644 inline hot\ndata 2\n{n % 2}\n\n\n'.encode()
        run([self.git, '-C', self.checkout, 'fast-import', '--quiet'], self.base, 'short history', stream)
        tip = self.native('rev-parse', 'short').decode().strip()
        self.native('push', '--quiet', remote, 'short:refs/heads/short')
        original = self.warmer
        self.warmer = dict(original, GIT_RS_WARM_CPU_LIMIT_MILLI='1000', GIT_RS_WARM_SEGMENT_EDGES='4',
                           GIT_RS_WARM_INITIAL_SEGMENTS='1')

        def ready():
            return self.artifacts(tip, INDEX) and self.holds_clear()

        with self.worker('short.log'):
            eventually(ready, 'short history did not finish across passes', seconds=60)
        self.drain()
        self.expire()
        # Leave the compact shortcut, but remove the raw tip record and
        # completed index. A fresh worker must not recompute the four edges.
        raw = self.artifacts(tip, EDGE)[HOT[0]]
        root = self.artifacts(tip, INDEX)[HOT[0]]
        self.cache_sql("UPDATE git_rs_cache.directory SET expires_at=clock_timestamp()-interval '1 second' "
                       f"WHERE namespace='{self.namespace}' AND payload IN ('{raw}','{root}') AND state='ready'")
        with self.worker('short-restart.log'):
            eventually(ready, 'short history was not recovered', seconds=60)
        self.warmer = original
        self.drain()
        require(not self.artifacts(tip, EDGE), 'recomputed a compacted short span on restart')
        with self.service('short-reader', self.observer_args(), self.foreground) as (metrics, port):
            self.parity(port, tip, [HOT[0]])
            require(b'git_rs_fixture_work_completions{kind="foreground"} 0\n' in http(metrics, '/metrics')[1],
                    'short history not reusable by a cold reader')
        self.drain()

    def extensions(self, remote, base):
        # A two-layer signed base, no worker, three real pushes. Change the
        # middle of one file while keeping the nested file byte-identical.
        roots = self.artifacts(base, INDEX)
        require(set(roots) == set(HOT), 'both base indexes required')
        below = self.native('rev-parse', f'{base}^').decode().strip()
        clone = self.directory / 'readback'
        run([self.git, 'clone', '-q', '--single-branch', '-b', 'main', remote, clone], self.base, 'native clone')
        stream = bytearray()
        for n in range(1, 102):
            body = f'stable\nedit {n}\nnew line\nnon-terminated'.encode()
            stream += (f'commit refs/heads/changes\ncommitter Fixture <a@example.invalid> {946686000+n} +0000\n'
                       f'data 4\nedit\n').encode()
            if n == 1:
                stream += f'from {base}\n'.encode()
            stream += f'M 100644 inline hot\ndata {len(body)}\n'.encode() + body + b'\n\n'
        run([self.git, '-C', self.checkout, 'fast-import', '--quiet'], self.base, 'linear suffix', stream)
        for depth in (1, 100, 101):
            tip = self.native('rev-parse', f'changes~{101-depth}').decode().strip()
            expected = self.oracle(tip, HOT[0])
            args = [*self.observer_args(seconds=90), '--watch-source', below]
            with self.service(f'extend-{depth}', args, self.foreground) as (metrics, port):
                start = monotonic()
                # The receive process owns a 120 s operation. Let it return
                # its status even for a bulk fast-forward in a debug build.
                run([self.git, '-C', self.checkout, 'push', '--quiet', remote, f'{tip}:{BRANCH}'],
                    self.base, f'native push to +{depth}', seconds=125)
                ack = monotonic()
                # No readiness poll, PG query, or oracle between ACK and GET.
                self.exact(port, tip, HOT[0], expected)
                eof = monotonic()
                self.exact(port, tip, HOT[0], expected)
                self.parity(port, tip, [HOT[1]])
                self.groups(port, tip, HOT[0], '2,3')
                self.groups(port, tip, HOT[0])
                self.groups(port, tip, HOT[1])
                self.groups(port, tip, HOT[1], '1,1')
                observed = http(metrics, '/metrics')[1].splitlines()
                for sample in (
                    f'git_rs_blame_lineage_extension_steps_total{{kind="fresh"}} {5 * depth}',
                    f'git_rs_blame_lineage_extension_steps_total{{kind="reused"}} {5 * 1002}',
                    f'git_rs_fixture_work_last_lineage_fresh{{kind="foreground"}} {depth}',
                    'git_rs_fixture_work_last_lineage_reused{kind="foreground"} 1002',
                    'git_rs_fixture_work_completions{kind="foreground"} 5',
                    'git_rs_fixture_watched_source_reads_total 0',
                    'git_rs_fixture_body_build_claims_total{outcome="owned"} 0',
                    'git_rs_blame_group_reuses_total 2',
                ):
                    require(sample.encode() in observed, f'+{depth} extension: expected {sample}')
                require(not any(self.artifacts(tip, k) for k in (INDEX, EDGE, BODY_KIND, MAP_KIND, SEED_KIND)),
                        'composed answer published')
                require(self.artifacts(base, INDEX) == roots, 'changed base during foreground reuse')
                # Non-tip reachability is allowed to walk older commits. This
                # also proves the provider watch was live on this reader.
                self.parity(port, base, HOT)
                self.parity(port, below, [HOT[0]])
                require(re.search(rb'(?m)^git_rs_fixture_watched_source_reads_total [1-9]', http(metrics, '/metrics')[1]),
                        'provider watch did not see its positive control')
                print(f'Synthetic +{depth}: push_ms={(ack-start)*1000:.1f} first_get_eof_ms={(eof-ack)*1000:.1f}',
                      flush=True)
            self.drain()
        self.native_index(clone, tip)
        run([self.git, '-C', clone, 'fsck', '--strict'], self.base, 'native readback fsck')
        # A hot directory hint with the wrong signer must not supply attribution.
        with self.service('rotated', [*args, '--checkpoint-fixture-key'], self.foreground) as (metrics, port):
            self.exact(port, tip, HOT[0], expected)
            observed = http(metrics, '/metrics')[1]
            require(b'git_rs_blame_lineage_extension_steps_total{kind="reused"} 0\n' in observed
                    and re.search(rb'(?m)^git_rs_fixture_watched_source_reads_total [1-9]', observed),
                    'unauthenticated ancestor did not fall back to physical history')
            require(self.artifacts(base, INDEX) == {HOT[1]: roots[HOT[1]]}, 'wrong invalidation scope')
        self.drain()

    def topology(self, remote):
        # Build a separate synthetic DAG. The merge takes lines from both
        # parents; a first-parent approximation cannot match this oracle.
        path, renamed = b'generated', b'renamed'
        rows = [f'generated row {i}\n'.encode() for i in range(20)]
        blob = b''.join(rows)
        left, right = b'left\n' + b''.join(rows[1:]), b''.join(rows[:-1]) + b'right\n'
        merged = b'left\n' + b''.join(rows[1:-1]) + b'right\n'
        stream = bytearray()

        def revision(mark, parents, name, data, mode='100644'):
            stream.extend(f'commit refs/heads/synth-{mark}\nmark :{mark}\n'
                          f'committer Fixture <a@example.invalid> {946690000+mark} +0000\ndata 3\ndag\n'.encode())
            for i, parent in enumerate(parents):
                stream.extend(f'{"merge" if i else "from"} :{parent}\n'.encode())
            stream.extend(b'deleteall\n')
            if mode == '160000':
                stream.extend(b'M 160000 :1 ' + name + b'\n')
            elif data is not None:
                stream.extend(f'M {mode} inline '.encode() + name + f'\ndata {len(data)}\n'.encode() + data + b'\n')
            stream.extend(b'\n')

        revision(1, [], path, blob)
        revision(2, [1], path, left)
        revision(3, [1], path, right)
        revision(4, [2, 3], path, merged)
        revision(5, [4], renamed, merged)
        revision(6, [5], renamed, merged + b'last', '100755')
        revision(7, [6], renamed, None)
        revision(8, [7], renamed, b'target')
        revision(9, [8], renamed, b'target', '120000')
        revision(10, [9], renamed, b'target')
        revision(11, [10], renamed, None, '160000')
        revision(12, [11], renamed, blob)
        run([self.git, '-C', self.checkout, 'fast-import', '--quiet'], self.base, 'generated DAG', stream)
        self.native('push', '--quiet', remote, 'synth-12:refs/heads/topology')
        sha = lambda n: self.native('rev-parse', f'synth-{n}').decode().strip()
        with self.service('topology', self.observer_args(seconds=90), self.foreground) as (metrics, port):
            for n in (4, 5, 6, 8, 9, 10):
                name = path if n == 4 else renamed
                expected = self.oracle(sha(n), name)
                if n == 4:
                    require(all(sha(p).encode() in expected for p in (2, 3)), 'not a mixed merge')
                self.exact(port, sha(n), name, expected)
            for n in (7, 11):
                require(http(port, f'{self.path_prefix}/blame/{sha(n)}?path=renamed') == (404, b''),
                        'absent path or gitlink served')
            # The gitlink is not a blob origin, even though its commit is local.
            direct = sha(12)
            expected = self.oracle(direct, renamed)
            require(expected.startswith(direct.encode()) and b'\nprevious ' not in expected,
                    'expected new file origins at the type change')
            self.exact(port, direct, renamed, expected)
            self.groups(port, direct, renamed, '2,5')
            require(not self.artifacts(direct, INDEX), 'linear index across a type change')
            require(b'git_rs_blame_lineage_extension_steps_total{kind="fresh"} 0\n' in http(metrics, '/metrics')[1],
                    'unexpected linear attribution on generated DAG')
        self.drain()
        print('Generated merge, rename, mode, delete/re-add, symlink and gitlink-to-file parity')

        # A distinct two-parent tip, not previously served, must be readable by
        # a cold observer without executing attribution or any fixed path slots.
        mixed = self.native('commit-tree', 'synth-4^{tree}', '-p', 'synth-2', '-p', 'synth-3',
                            '-m', 'another mixed merge').decode().strip()
        self.native('push', '--quiet', remote, f'{mixed}:refs/heads/mixed')
        old = self.warmer
        self.warmer = dict(old, GIT_RS_WARM_MEMORY_LIMIT_BYTES=str(16 << 30),
                           GIT_RS_WARM_GRAPH_SECONDS='604800', GIT_RS_WARM_GRAPH_LANES='2',
                           GIT_RS_WARM_MIN_COMMITS='2')
        for seconds in ('1', '604801'):
            invalid = dict(self.warmer, GIT_RS_BLAME_RESOURCE_PROFILE='large-v1', GIT_RS_WARM_GRAPH_SECONDS=seconds)
            run([self.cli, 'warm-repository'], invalid, 'invalid graph budget',
                failure=b'GIT_RS_WARM_GRAPH_SECONDS must be in 2..=604800')
        first = None
        for label in ('graph.log', 'graph-restart.log'):
            self.expire()
            with self.worker(label):
                eventually(lambda: 'failures=0' in (self.directory / label).read_text()
                           and path in self.artifacts(mixed, BODY_KIND),
                           'missing authenticated DAG result', seconds=180)
            self.drain()
            current = self.artifacts(mixed, BODY_KIND)[path]
            if first is not None:
                require(current == first, 'graph restart republished a usable body')
            first = current
        self.warmer = old
        with self.service('graph-reader', self.observer_args(seconds=90), self.foreground) as (metrics, port):
            self.parity(port, mixed, [path])
            require(b'git_rs_fixture_body_hits_total 1\n' in http(metrics, '/metrics')[1],
                    'merge attribution was recomputed instead of served from the graph body')
        self.drain()

    def rotation(self, push, base):
        # A single real worker, no sleeps to manufacture ordering. Make three
        # unchanged peers due only after the first confirmed hot-path block.
        run([self.cli, 'init-source', '--use-app-credentials', '*', 'bob'], self.source, 'scope discovery')
        small = self.native('rev-parse', f'{base}~999').decode().strip()
        moved = self.native('rev-parse', f'{base}~998').decode().strip()
        slugs = ['rotate/long', 'rotate/a', 'rotate/b', 'rotate/c']
        urls = [f'http://127.0.0.1:{push}/{slug}.git' for slug in slugs]
        repos = []
        for slug, url in zip(slugs, urls):
            run([self.cli, 'create', slug, 'writer'], self.source, 'create rotation fixture')
            self.native('push', '--quiet', url, f'{small if repos else base}:{BRANCH}')
            run([self.cli, 'grant', slug, 'writer', 'bob', 'reader', 'refs/'], self.writer, 'reader grant')
            repos.append(self.admin(f"SELECT id FROM git_rs.repositories WHERE slug='{slug}'"))
        hot, *peers = repos
        self.admin("INSERT INTO git_rs.warm_progress(worker,repo_id,observed,principal,due,lease_until) "
                   "SELECT session_user,id,generation,'bob','infinity','-infinity' FROM git_rs.repositories "
                   "WHERE slug IN ('rotate/a','rotate/b','rotate/c')")
        self.warmer = dict(self.foreground, GIT_RS_WARM_MEMORY_LIMIT_BYTES=str(4 << 30),
                           GIT_RS_WARM_CPU_LIMIT_MILLI='1000', GIT_RS_WARM_MIN_COMMITS='1',
                           GIT_RS_WARM_SEGMENT_EDGES='64', GIT_RS_WARM_QUANTUM_PAUSE_MS='1000',
                           GIT_RS_DEBUG_TIMINGS='1')
        paths = {BORDER, *HOT}
        # Fail only the middle target on the large repository. The last must
        # still complete, and the failed one must be retried after recovery.
        suffix = base + len(HOT[0]).to_bytes(4, 'big').hex() + HOT[0].hex()
        self.cache_sql("CREATE FUNCTION git_rs_cache.refuse_edge() RETURNS trigger LANGUAGE plpgsql AS $$ "
                       f"BEGIN IF NEW.namespace='{self.namespace}' AND EXISTS (SELECT FROM git_rs_cache.jobs j "
                       "WHERE j.namespace=NEW.namespace AND j.key_hash=NEW.key_hash "
                       f"AND position(convert_to('{hot}','UTF8') in j.canonical)>0 "
                       f"AND position(convert_to('{EDGE}','UTF8') in j.canonical)>0 "
                       f"AND right(encode(j.canonical,'hex'),{len(suffix)})='{suffix}') "
                       "THEN RAISE EXCEPTION 'fixture refuses one edge'; END IF; RETURN NEW; END $$; "
                       "CREATE TRIGGER refuse_edge BEFORE INSERT OR UPDATE ON git_rs_cache.directory "
                       "FOR EACH ROW EXECUTE FUNCTION git_rs_cache.refuse_edge();")
        with self.worker('rotate.log') as child:
            try:
                self.stop_at(child, 'rotate.log', r'lineage_quantum .* fresh=[1-9]\d* ', seconds=90)
                old = self.artifacts(None, EDGE, hot)
                require((base, BORDER) in old and self.holds_clear(*repos), 'missing hold-free first block')
                self.admin("UPDATE git_rs.warm_progress SET due='-infinity' "
                           "WHERE worker=session_user AND due='infinity'")
                child.send_signal(signal.SIGCONT)

                def ready(tip, repo):
                    require(child.poll() is None, 'serial worker exited')
                    return set(self.artifacts(tip, INDEX, repo)) == paths

                eventually(lambda: all(ready(small, repo) for repo in peers),
                           'overdue small peers did not rotate', seconds=90)
                require(not self.artifacts(base, INDEX, hot), 'hot path held worker until publication')
                self.native('push', '--quiet', urls[1], f'{moved}:{BRANCH}')
                eventually(lambda: ready(moved, peers[0]), 'changed peer lost while rotating', seconds=90)
                eventually(lambda: set(self.artifacts(base, INDEX, hot)) == {BORDER, HOT[1]},
                           'failed path blocked later work', seconds=120)
            finally:
                self.cache_sql("DROP TRIGGER refuse_edge ON git_rs_cache.directory; "
                               "DROP FUNCTION git_rs_cache.refuse_edge();")
            eventually(lambda: ready(base, hot), 'retry lost interrupted target', seconds=120)
            require(old.items() <= self.artifacts(None, EDGE, hot).items(), 'rotation replaced saved work')
            require('lineage_ready fresh=1001 reused=0 ' in (self.directory / 'rotate.log').read_text(),
                    'resident prefix replayed instead of resuming')
        self.drain(*repos)
        for slug in slugs:
            run([self.cli, 'grant', slug, 'writer', 'bob', 'none', 'refs/'], self.writer, 'end rotation fixture')
        print('One worker, three overdue peers, hot-path suspension, new tip and retry passed')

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
        self.drain(*repos)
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
            print('Populated v3 refresh twice, stale claim fencing, rollback and ACL passed', flush=True)
            with self.worker('interrupted.log') as child:
                match = self.stop_at(child, 'interrupted.log',
                                     r'lineage_quantum .* fresh=([1-9]\d*) reused=(\d+) pressure=', seconds=90)
                confirmed = sum(map(int, match.groups()))
                require(self.admin("SELECT count(*) FROM git_rs.warm_progress "
                                   f"WHERE worker='{self.login}' AND repo_id='{self.repo}' "
                                   "AND claim IS NOT NULL AND lease_until>clock_timestamp()") == '1',
                        'interrupted worker must still own its scheduling claim')
                old = self.artifacts(None, EDGE)
                require((base, HOT[0]) in old and not self.artifacts(base, INDEX),
                        'interruption must follow confirmed work and precede completion')
                child.send_signal(signal.SIGKILL)
                require(child.wait(timeout=10) == -signal.SIGKILL, 'worker was not killed at the boundary')
            self.drain()
            self.expire()
            self.warmer.pop('GIT_RS_WARM_QUANTUM_PAUSE_MS')
            with self.worker() as live:
                def ready():
                    require(live.poll() is None, 'replacement worker exited')
                    return self.pass_logged('commits=1001 heads=1 selected=2 failures=0')
                eventually(ready, 'resumed worker failed', seconds=180)
                restored = re.search(r'lineage_ready fresh=(\d+) reused=(\d+)', (self.directory / 'warmer.log').read_text())
                require(restored and int(restored[2]) >= confirmed and sum(map(int, restored.groups())) == 1001,
                        'restart lost confirmed work')
                require(old.items() <= self.artifacts(None, EDGE).items(), 'restart replaced confirmed blocks')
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
                    # A missing continuation does not make the authenticated
                    # prefix replaceable. Repair the gap under its own key.
                    prefixes = self.artifacts(tip, INDEX)
                    require(set(prefixes) == set(HOT), 'missing layered tip')
                    self.cache_sql("UPDATE git_rs_cache.directory SET expires_at=clock_timestamp()-interval '1 second' "
                                   f"WHERE namespace='{self.namespace}' AND payload='{roots[HOT[0]]}' AND state='ready'")

                    def repaired():
                        require(live.poll() is None, 'worker exited during gap repair')
                        require(self.artifacts(tip, INDEX) == prefixes, 'expired a verified prefix')
                        current = self.artifacts(base, INDEX)
                        require(current.get(HOT[1]) == roots[HOT[1]], 'unrelated base replaced')
                        return HOT[0] in current and current[HOT[0]] != roots[HOT[0]]

                    eventually(repaired, 'historical continuation not repaired', seconds=45)
                    self.parity(port, tip, [HOT[0]])
                    self.parity(port, base, [HOT[0]])
                    require(b'git_rs_fixture_work_completions{kind="foreground"} 0\n' in http(metrics, '/metrics')[1],
                            'repaired lineage fell back to ordinary attribution')
                    self.grant('alice', 'none')
                    self.revoked(metrics, port, self.path_prefix, tip)
            self.drain()
            self.grant('alice', 'reader')
            self.short_span(remote)
            self.extensions(remote, tip)
            self.topology(remote)
            self.grant('alice', 'none')
            self.rotation(push, base)
            self.consumers(push, base)
        print('Passed adaptive restart, threshold, push, old/new native parity and ACL')


if __name__ == '__main__':
    args = fixture_parser(__doc__).parse_args()
    args.cache_placement = 'all-pg'
    args.root_repository = False
    Adaptive(args).exercise()
