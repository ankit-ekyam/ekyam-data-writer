from typing import Dict, Type, Callable
from .base import ITransformerPlugin
from .writer_strategy import IWriterPlugin

TRANSFORMER_PLUGINS: Dict[str, Type["ITransformerPlugin"]] = {}
WRITER_PLUGINS: Dict[str, Type["IWriterPlugin"]] = {}

def register_transformer(destination_name: str) -> Callable:
    def decorator(cls: Type["ITransformerPlugin"]):
        TRANSFORMER_PLUGINS[destination_name] = cls
        return cls
    return decorator

def register_writer(destination_name: str) -> Callable:
    def decorator(cls: Type["IWriterPlugin"]):
        WRITER_PLUGINS[destination_name] = cls
        return cls
    return decorator