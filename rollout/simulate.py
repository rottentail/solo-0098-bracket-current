"""Fault injection for the interrupted-replacement rehearsal.

A rule names one pool and one target version that will fail its health probe
on the *first* attempt only. The build is marked with a ``-broken`` suffix, so
the process keeps answering API calls while its health endpoint returns 503 —
the same shape as a real bad image. The rule is burned after the first attempt,
so rerunning the same request against the recovered stack proceeds normally.
"""
import json
import os


class Simulator:
    def __init__(self, path, rules=None):
        self.path = path
        self.rules = dict(rules or {})
        self.burned = {}

    def load(self):
        try:
            with open(self.path) as stream:
                stored = json.load(stream)
        except (OSError, ValueError):
            return self
        if isinstance(stored.get('burned'), dict):
            self.burned = stored['burned']
        return self

    def save(self):
        if not self.path:
            return
        os.makedirs(os.path.dirname(self.path) or '.', exist_ok=True)
        temporary = self.path + '.tmp'
        with open(temporary, 'w') as stream:
            json.dump({'burned':self.burned, 'rules':self.rules}, stream, indent=1)
        os.replace(temporary, self.path)

    def broken(self, pool, version):
        """True once for a configured (pool, version) pair."""
        if self.rules.get(pool) != version or self.burned.get(pool) == version:
            return False
        self.burned[pool] = version
        self.save()
        return True

    def attempt(self, pool, version):
        return version + '-broken' if self.broken(pool, version) else version

    @staticmethod
    def parse_rules(values):
        rules = {}
        for value in values or ():
            pool, _, version = value.partition('=')
            if not pool or not version:
                raise SystemExit(f'--break-on 需要 池=版本 的形式，收到 {value!r}')
            rules[pool.strip()] = version.strip()
        return rules
