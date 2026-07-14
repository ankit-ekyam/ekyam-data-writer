from abc import ABC, abstractmethod

class IWriterStrategy(ABC):
    def __init__(self):
        try:
            pass
        except Exception as ex:
            raise ex

    @abstractmethod
    def execute(self):
        try:
            pass
        except Exception as ex:
            raise ex