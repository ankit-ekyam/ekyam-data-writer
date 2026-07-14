from typing import Dict, Type, Callable
from .writer_base_template import IWriterStrategy

WRITER_STRATEGIES: Dict[str, Type["IWriterStrategy"]] = {}

def accept_class(protocol_name: str) -> Callable:
    def decorator(cls: Type["IWriterStrategy"]):
        WRITER_STRATEGIES[protocol_name] = cls
        return cls
    return decorator