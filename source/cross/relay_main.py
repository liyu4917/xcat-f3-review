"""XCAT-Cross relay 独立启动入口 (供 PyInstaller 打包).

直接运行: python -m cross.relay_main [--config relay.json] [--verbose]
打包后:   XCATCrossRelay.exe [--config relay.json] [--verbose]
"""
import multiprocessing
import sys

from cross.relay import main


if __name__ == "__main__":
    multiprocessing.freeze_support()
    sys.exit(main())
