import secrets


def current(db, job):
    return db.execute('SELECT * FROM leases WHERE job=? AND attempt=?',
                      (job['seq'], job['attempt'])).fetchone()


def issue(db, job, route, now, duration):
    token = secrets.token_hex(20)
    attempt = job['attempt'] + 1
    deadline = now + duration
    db.execute('UPDATE jobs SET state=\'leased\',attempt=? WHERE seq=?', (attempt, job['seq']))
    db.execute('INSERT INTO leases(token,job,pool,epoch,attempt,issued,deadline,initial_ms) '
               'VALUES(?,?,?,?,?,?,?,?)',
               (token, job['seq'], route['pool'], route['epoch'], attempt, now, deadline, duration))
    return {'id': job['seq'], 'item': job['item'], 'token': token, 'attempt': attempt,
            'pool': route['pool'], 'epoch': route['epoch'], 'issued': now,
            'deadline': deadline, 'initial_ms': duration}
