"""Print the build stamp of this process as JSON.

The rollout entry execs this inside a pool container to read the version that
is actually running, rather than trusting the tag the orchestrator requested.
"""
import json

from .config import POOL, ROLE
from .version import stamp


def main():
    print(json.dumps(stamp(ROLE, POOL), ensure_ascii=False))


if __name__ == '__main__':
    main()
