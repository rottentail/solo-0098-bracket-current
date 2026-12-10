"""本地无 Docker 启动器：启动一个汐签服务角色并把 Redis 通知置为空操作。

Redis 在本系统中只承担即时唤醒；镜像按持久日志定期追赶是权威路径，
因此本地验证可以安全地桩掉 bell，而完整保留 HTTP、SQLite 事务、
线路切换与双边复制流程。
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from current import bell  # noqa: E402

bell.ring = lambda *_args, **_kwargs: None
bell.wait = lambda *_args, **_kwargs: None

from current.main import main  # noqa: E402

if __name__ == '__main__':
    main()
