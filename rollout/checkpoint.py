"""Rollout checkpoint.

The entry keeps a small JSON file of orchestration facts so a run interrupted
mid-replacement can be resumed: the last version each side was observed to
serve healthily, and which sides already completed. It is never consulted as
business truth when the live system can answer; live versions, routes and
volumes always win. It exists only to know which image to bring a stopped side
back with.
"""
import json
import os
from pathlib import Path


class Checkpoint:
    def __init__(self, path):
        self.path = Path(path)
        self.data = {'good':{}, 'done':{}, 'attempts':[]}

    def load(self):
        try:
            with open(self.path) as stream:
                stored = json.load(stream)
        except (OSError, ValueError):
            return self
        for key in ('good', 'done', 'attempts'):
            if isinstance(stored.get(key), type(self.data[key])):
                self.data[key] = stored[key]
        return self

    def save(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temporary = self.path.with_suffix('.tmp')
        with open(temporary, 'w') as stream:
            json.dump(self.data, stream, ensure_ascii=False, indent=1, sort_keys=True)
        os.replace(temporary, self.path)

    def good(self, pool, version=None):
        if version is not None:
            self.data['good'][pool] = version
        return self.data['good'].get(pool)

    def done(self, pool, version=None):
        if version is not None:
            self.data['done'][pool] = version
        return self.data['done'].get(pool)

    def attempt(self, record):
        self.data['attempts'].append(record)
        del self.data['attempts'][:-20]
