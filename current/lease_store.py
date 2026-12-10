import secrets


def current(db, job):
    return db.execute('SELECT * FROM leases WHERE job=? AND attempt=?',
                      (job['seq'], job['attempt'])).fetchone()


def issue(db, job, route, now, duration):
    token = secrets.token_hex(20)
    attempt = job['attempt'] + 1
    db.execute('UPDATE jobs SET state=\'leased\',attempt=? WHERE seq=?', (attempt, job['seq']))
    db.execute('INSERT INTO leases VALUES(?,?,?,?,?,?,?)',
               (token, job['seq'], route['pool'], route['epoch'], attempt, now, now + duration))
    return {'id': job['seq'], 'item': job['item'], 'kind': job['kind'], 'token': token,
            'attempt': attempt, 'pool': route['pool'], 'epoch': route['epoch'],
            'deadline': now + duration}
