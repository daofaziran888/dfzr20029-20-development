"""pytest 引导：无论用 ``python -m pytest`` 还是 ``pytest`` 控制台脚本、
从哪个工作目录启动，都把后端根目录加入 ``sys.path``，保证 ``import app`` 可用。"""
from __future__ import annotations

import sys
from pathlib import Path

BACKEND_ROOT = Path(__file__).resolve().parent
if str(BACKEND_ROOT) not in sys.path:
    sys.path.insert(0, str(BACKEND_ROOT))
