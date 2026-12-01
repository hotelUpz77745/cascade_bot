# ============================================================
# FILE: main.py
# ROLE: Clean async entrypoint launching BotOrchestrator with graceful shutdown
# ============================================================

from __future__ import annotations

import asyncio
import signal

from c_log import UnifiedLogger
from consts import (
    ANALYTICS_DIR,
    APP_CFG,
    APP_MODE,
    APP_NAME,
    BINANCE_API_KEY,
    BINANCE_API_SECRET,
    CACHE_DIR,
    LOG_DIR,
    RUNTIME_DIR,
    STATE_ROOT,
    STRATEGIES_DIR,
    TG_CHAT_ID_OVERRIDE,
    resolve_tg_token,
)
from CORE.orchestrator import BotOrchestrator


async def run_bot() -> None:
    logger = UnifiedLogger("main")
    tg_token = resolve_tg_token(APP_MODE)
    logger.info(f"[MAIN] Booting {APP_NAME} in mode={APP_MODE}")

    orchestrator = BotOrchestrator(
        app_cfg=APP_CFG,
        state_root=STATE_ROOT,
        strategies_dir=STRATEGIES_DIR,
        runtime_dir=RUNTIME_DIR,
        analytics_dir=ANALYTICS_DIR,
        cache_dir=CACHE_DIR,
        logs_dir=LOG_DIR,
        api_key=BINANCE_API_KEY,
        api_secret=BINANCE_API_SECRET,
        tg_token=tg_token,
        tg_chat_override=TG_CHAT_ID_OVERRIDE,
    )

    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda: asyncio.create_task(orchestrator.stop()))
        except NotImplementedError:
            # Windows ProactorEventLoop falls back to KeyboardInterrupt
            pass

    try:
        await orchestrator.start()
    except (KeyboardInterrupt, asyncio.CancelledError):
        logger.info("[MAIN] Stop signal received.")
    finally:
        await orchestrator.stop()


def main() -> None:
    try:
        asyncio.run(run_bot())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()



# source C:/Users/User/Desktop/My_Pro/HP_EliteBook_735_old/WORKSPACE/COMMON/.ssh-autostart.sh