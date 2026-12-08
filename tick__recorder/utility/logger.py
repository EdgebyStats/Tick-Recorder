import logging


class FlagLogger(logging.LoggerAdapter):
    def process(self, msg, kwargs):
        return msg, kwargs 
    
    def log(self, level, msg, *args, enabled=True, **kwargs):
        if enabled:
            super().log(level, msg, *args, **kwargs)
        
def get_logger(name: str = "tick") -> FlagLogger:
    return FlagLogger(logging.getLogger(name), {})
# Module-level Logger - configured once on import 

_raw_logger = logging.getLogger("tick")
if not _raw_logger.handlers:
    _h = logging.StreamHandler()
    _h.setFormatter(logging.Formatter("%(asctime)s [%(levelname)s] %(message)s"))
    _raw_logger.addHandler(_h)
    _raw_logger.setLevel(logging.INFO)

logger = FlagLogger(_raw_logger, {})