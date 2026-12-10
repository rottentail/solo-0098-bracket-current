# 存量兼容演练报告

- run: `20261210-030614-3f4637`
- 检查项：22，全部通过：True

| 检查 | 结果 | 细节 |
| --- | --- | --- |
| legacy crossing generation preserved | ✅ | {'shelf': ('reed', 1), 'shoal': ('mist', 2), 'silt': ('reed', 1)} |
| untouched bands stay reed/1 | ✅ | {'shelf': ('reed', 1), 'shoal': ('mist', 2), 'silt': ('reed', 1)} |
| legacy live job readable with same attempt | ✅ | {'seq': 1, 'sender': 'compat-legacy-ops', 'key': 'legacy-live', 'band': 'silt', 'item': 'index-legacy-live', 'state': 'leased', 'ready_at': 1796871975168, 'atte |
| baseline long credential still live under refactored rules | ✅ | {'lease_live': True, 'claimable': False, 'reason': 'lease_live'} |
| legacy lease line identity preserved | ✅ | [{'attempt': 1, 'pool': 'reed', 'epoch': 1, 'issued': 1796871975815, 'deadline': 1796871990815, 'outcome': None, 'event': None, 'committed': None}] |
| baseline credential accepted by refactored settle | ✅ | {'id': 1, 'outcome': 'done', 'committed': 1796871977415, 'event': 6, 'pool': 'reed', 'epoch': 1, 'replay': False} |
| legacy credential receipt redelivers same event | ✅ | {'id': 1, 'outcome': 'done', 'committed': 1796871977415, 'event': 6, 'pool': 'reed', 'epoch': 1, 'replay': True} |
| legacy credential conflicting disposition rejected | ✅ | {'code': 'outcome_conflict', 'message': '该凭据已有不同的处置结果'} |
| baseline registered receipt replays original event | ✅ | {'got': 3, 'seed': 3} |
| baseline receipt conflict still 409 | ✅ | {'code': 'outcome_conflict', 'message': '该凭据已有不同的处置结果'} |
| baseline expired token still rejected | ✅ | {'code': 'lease_elapsed', 'message': '领取凭据已失效'} |
| baseline second-attempt credential still committable | ✅ | {'id': 4, 'outcome': 'failed', 'committed': 1796871977524, 'event': 7, 'pool': 'reed', 'epoch': 1, 'replay': False} |
| legacy cross-line old credential confirms on old line after upgrade | ✅ | {'id': 5, 'outcome': 'done', 'committed': 1796871977623, 'event': 8, 'pool': 'reed', 'epoch': 1, 'replay': False} |
| refactored intake works on legacy database | ✅ | {'id': 9, 'replay': False} |
| new journal position continues after legacy chain | ✅ | {'new_id': 9, 'legacy_finish_event': 3} |
| refactored claim on upgraded legacy route | ✅ | {'id': 9, 'item': 'index-upgrade-new', 'token': '13607c286fe7f10450ff2d84da52a72fa309dc39', 'attempt': 1, 'pool': 'reed', 'epoch': 1, 'deadline': 1796871981877} |
| refactored settle on upgraded data | ✅ | {'id': 9, 'outcome': 'done', 'committed': 1796871977890, 'event': 10, 'pool': 'reed', 'epoch': 1, 'replay': False} |
| both legacy volumes reconcile after upgrade | ✅ | [{'pool': 'reed', 'volume': '1873022bde6312d4', 'head': 10, 'fence': 10, 'status': 'ready', 'digest': '506e895765b6896f0b585bc9438f778151a9b6131c4aa9990e010f34e |
| causal graph/invariants clean after upgrade | ✅ | [] |
| desk sqlite integrity ok | ✅ | ok |
| reed legacy volume integrity and chain | ✅ | {'integrity': 'ok', 'chain_ok': True} |
| mist legacy volume integrity and chain | ✅ | {'integrity': 'ok', 'chain_ok': True} |
