"""XCAT-Cross 主入口.

在 v18 controller + UI 基础上挂载快车道 receiver:
  controller.initialize() -> 起本地从账号 worker
  bridge -> WSS 连 VPS relay, 收到事件直喂 controller._dispatch_event
  Qt UI 正常显示 (从账号配置、状态、日志全部复用)

启动: python cross_main.py [--config receiver.json] [--data-dir DIR]
"""
import argparse
import multiprocessing
import os
import sys


def main() -> int:
    multiprocessing.freeze_support()

    ap = argparse.ArgumentParser(description="XCAT-Cross 主程序")
    ap.add_argument("--config", default="receiver.json")
    ap.add_argument("--data-dir", default=None)
    args = ap.parse_args()

    from app.controller import AppController
    from app.database.repository import default_data_dir
    from app.logging_setup import setup_logging
    from app.main_app import bootstrap_app, run_app
    from cross.bridge import ReceiverConfig, run_bridge

    # 日志落盘到 data_dir/logs/tradingcopier.log, 便于诊断 worker/specs/下单。
    # data_dir 与 AppController 保持完全一致 (默认 %LOCALAPPDATA%\TradingCopier),
    # 绝不改数据库位置。
    effective_data_dir = args.data_dir or default_data_dir()
    try:
        log_path = setup_logging(effective_data_dir, console=True, level="INFO")
        print(f"[XCAT-Cross] 日志: {log_path}")
    except Exception as exc:
        print(f"[XCAT-Cross] 日志初始化失败: {exc}")

    cfg_path = args.config
    if not os.path.isabs(cfg_path):
        # PyInstaller onedir 下 __file__ 指向 _internal/, 但用户配置放在 exe 同目录.
        # 依次找: 当前工作目录 -> exe 同目录 -> __file__ 同目录
        candidates = [
            os.path.abspath(cfg_path),
            os.path.join(os.path.dirname(sys.executable), cfg_path),
            os.path.join(os.path.dirname(os.path.abspath(__file__)), cfg_path),
        ]
        cfg_path = next((p for p in candidates if os.path.exists(p)), candidates[0])
    if not os.path.exists(cfg_path):
        cfg_path = cfg_path.replace(".json", ".json.example")
    cfg = ReceiverConfig.load(cfg_path)

    if cfg.token == "CHANGE_ME":
        print("[XCAT-Cross] 警告: 请先把 receiver.json 的 token 改成与 VPS 一致")

    controller = AppController(data_dir=args.data_dir)
    # 标记 cross 模式: 远程 MASTER 不走本地 MT5 worker (信号来自 WSS bridge)
    controller.cross_mode = True

    # 锁2：券商优惠令牌的账号绑定校验（填从账号时联网查会员站，非快车道）。
    # sub_token / member_api_url 来自 receiver.json；未配置则校验自动跳过。
    try:
        from cross.subscription_binding import AccountBindingGate
        controller.account_binding_gate = AccountBindingGate(
            member_api_url=getattr(cfg, "member_api_url", ""),
            sub_token=getattr(cfg, "sub_token", ""),
        )
    except Exception as exc:
        print(f"[XCAT-Cross] 账号绑定校验初始化跳过: {exc}")

    controller.initialize()

    # 关键: 授权闸门必须在启动信号 bridge 之前完成. 否则未授权用户仍能收信号.
    app = bootstrap_app(controller, config_path=cfg_path)
    if app is None:
        return 1
    # 会员登录后重新载入 receiver.json, 拿到自动写入的令牌与连接地址.
    cfg = ReceiverConfig.load(cfg_path)

    # 未订阅：进只读界面，不建 bridge（连不上也没意义）。
    member_info = getattr(controller, "member_info", None)
    need_subscribe = bool(member_info and member_info.get("need_subscribe"))
    if need_subscribe:
        print("[XCAT-Cross] 会员未订阅信号源：进入只读模式，跟单未启动。请到会员站订阅。")

    # 黄页发现 + 自动建连 (免填 IP): 拉到主账号后直接按黄页里的 ip/port/token
    # 建 bridge, 不再依赖 receiver.json 里写死的 IP. 每个主账号一条独立 bridge.
    receivers = []
    discovered = []
    if need_subscribe:
        pass  # 只读模式：不发现、不建连
    elif cfg.directory_url:
        try:
            from cross.directory import fetch_masters
            discovered = fetch_masters(cfg.directory_url,
                                       client_token=cfg.directory_token)
            print(f"[XCAT-Cross] 黄页发现 {len(discovered)} 个主账号")
        except Exception as exc:
            print(f"[XCAT-Cross] 黄页拉取失败 (不影响静态配置): {exc}")

    if discovered and cfg.auto_connect_directory:
        from cross.directory import build_connection_url
        from cross.protocol import now_ms
        import copy
        for m in discovered:
            dcfg = copy.copy(cfg)
            dcfg.url = build_connection_url(m)
            if m.get("token"):
                dcfg.token = m["token"]
            if m.get("source_id"):
                dcfg.source_id = m["source_id"]
            dmaster_tid = str(m.get("master_tid") or "") or None
            r = run_bridge(controller, dcfg, master_tid=dmaster_tid)
            receivers.append(r)
            line = (f"黄页自动连接 login={m.get('login')} "
                    f"tid={dmaster_tid or 'broadcast'} url={dcfg.url}")
            print(f"[XCAT-Cross] {line}")
            controller.store.add_activity(now_ms(), line, "info")
    elif not need_subscribe:
        # 未启用自动建连或黄页无条目: 走 receiver.json 静态配置 (旧行为)
        master_tid = cfg.master_tid or None
        receivers.append(run_bridge(controller, cfg, master_tid=master_tid))
        print(f"[XCAT-Cross] 快车道已启动: {cfg.url} (source={cfg.source_id}, "
              f"master_tid={master_tid or 'broadcast'}, "
              f"master_login={cfg.master_login})")

    try:
        return run_app(controller, app=app)
    finally:
        for r in receivers:
            r.stop()


if __name__ == "__main__":
    sys.exit(main())
