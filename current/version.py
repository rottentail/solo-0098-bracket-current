"""Build identity baked into each image.

The version string is supplied as a build argument, so two images built from
the same tree can still be told apart from a running container through
``GET /version``. A version ending in ``-broken`` keeps the process serving
API traffic but deliberately fails its health probe; the rolling drill uses
that to interrupt one side's replacement without touching the other side.
"""
import os

VERSION = os.environ.get('VERSION', 'dev')
BROKEN = VERSION.endswith('-broken')


def healthy():
    return not BROKEN


def stamp(role, pool):
    return {'version': VERSION, 'role': role, 'pool': pool or None,
            'health': 'ok' if healthy() else 'broken'}
