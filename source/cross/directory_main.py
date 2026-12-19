"""XCAT-Cross 黄页服务入口 (打包用)."""
import logging
import os
import sys


def _config_path() -> str:
    # 依次找: 当前目录 -> exe 同目录 -> __file__ 同目录
    name = "directory.json"
    candidates = [
        os.path.abspath(name),
        os.path.join(os.path.dirname(getattr(sys, "executable", sys.argv[0])), name),
        os.path.join(os.path.dirname(os.path.abspath(__file__)), name),
        os.path.join(os.path.dirname(os.path.abspath(__file__)), name + ".example"),
    ]
    for p in candidates:
        if os.path.exists(p):
            return p
    return candidates[0]


def main() -> None:
    from cross.directory import run_directory
    import json
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    cfg = {}
    p = _config_path()
    if os.path.exists(p):
        try:
            cfg = json.loads(open(p, encoding="utf-8").read())
        except Exception as exc:
            logging.error("读取配置失败 %s: %s", p, exc)
    print(f"[XCAT-Cross Directory] config: {p}")
    run_directory(
        host=cfg.get("host", "0.0.0.0"),
        port=int(cfg.get("port", 8790)),
        data_file=cfg.get("data_file", "directory_data.json"),
        admin_token=cfg.get("admin_token", ""),
        ttl_sec=int(cfg.get("ttl_sec", 300)),
    )


if __name__ == "__main__":
    main()
