from __future__ import annotations

import json
import logging
import urllib.request

from twisted.internet import threads

logger = logging.getLogger("tick.alerts")

class TelegramNotifier:
    def __init__(self, bot_token: str | None, chat_id: str | int | None, timeout_s: float = 10.0) -> None:
        self.bot_token = bot_token 
        self.chat_id = chat_id 
        self.timeout_s = timeout_s 

    @property 
    def enabled(self) -> bool:
        return bool(self.bot_token and self.chat_id)
    
    def send(self, text: str) -> None:
        if not self.enabled:
            return 
        
        def _post() -> None: 
            url = f"https://api.telegram.org/bot{self.bot_token}/sendMessage"
            payload = json.dumps({"chat_id": self.chat_id, "text": text}).encode("utf-8")
            req = urllib.request.Request(
                url,
                data=payload,
                headers={"Content-Type": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                resp.read()

        d = threads.deferToThread(_post)
        d.addErrback(lambda f: logger.warning("Telegram alert failed: %s", f.getErrorMessage()))
    
