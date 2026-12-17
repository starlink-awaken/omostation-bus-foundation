#!/usr/bin/env bash
# Bus Foundation 自检演示。
# 运行：cd omostation-bus-foundation && uv run bash examples/bus_demo.sh
set -euo pipefail
echo "== 包可导入性 =="
uv run python -c "import bus_foundation; print('bus_foundation OK', getattr(bus_foundation,'__version__','-'))" || \
  uv run python -c "import importlib, pkgutil; print([m.name for m in pkgutil.iter_modules()][:10])"
echo
echo "== 测试 =="
uv run pytest tests/ -q 2>&1 | tail -5 || true
