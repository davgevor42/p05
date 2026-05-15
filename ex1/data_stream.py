import abc
import typing


class DataProcessor(abc.ABC):
    def __init__(self) -> None:
        self.data_store: list[str] = []
        self.index = 0

    @abc.abstractmethod
    def validate(self, data: typing.Any) -> bool:
        pass

    @abc.abstractmethod
    def ingest(self, data: typing.Any) -> None:
        pass

    def output(self) -> tuple[int, str]:
        out: tuple[int, str] = (self.index, self.data_store[self.index])
        self.index += 1
        return (out)


class NumericProcessor(DataProcessor):
    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, (int, float)):
            return (True)
        if isinstance(data, list):
            return all(isinstance(i, (int, float)) for i in data)
        return (False)

    def ingest(self, data: typing.Any) -> None:
        try:
            if (self.validate(data) is True):
                if isinstance(data, list):
                    for i in data:
                        self.data_store += [str(i)]
                else:
                    self.data_store += [str(data)]
            else:
                raise ValueError("Got exception: Improper numeric data")
        except ValueError as e:
            print(e)


class TextProcessor(DataProcessor):
    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, (str)):
            return (True)
        if isinstance(data, list):
            return all(isinstance(i, (str)) for i in data)
        return (False)

    def ingest(self, data: typing.Any) -> None:
        try:
            if (self.validate(data) is True):
                if isinstance(data, list):
                    for i in data:
                        self.data_store += [i]
                else:
                    self.data_store += [data]
            else:
                raise ValueError("Got exception: Improper text data")
        except ValueError as e:
            print(e)


class LogProcessor(DataProcessor):
    def validate(self, data: typing.Any) -> bool:
        if isinstance(data, dict):
            return all(isinstance(k, str) and isinstance(v, str)
                       for k, v in data.items())
        if isinstance(data, list):
            return all(isinstance(i, (dict)) for i in data)
        return (False)

    def ingest(self, data: typing.Any) -> None:
        try:
            if (self.validate(data) is True):
                if isinstance(data, list):
                    for i in data:
                        self.data_store.append(" : ".join(str(v)
                                               for v in i.values()))
                elif isinstance(data, dict):
                    for k, v in data.items():
                        self.data_store.append(f"{k}: {v}")
            else:
                raise ValueError("Got exception: Improper Log data")
        except ValueError as e:
            print(e)


class DataStream():
    def __init__(self):
        self.processors = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.processors.append(proc())

    def process_stream(self, stream: list[typing.Any]) -> None:
        for proc in self.processors:
            for item in stream:
                if proc.validate(item):
                    proc.ingest(item)
                else:
                    print(f"DataStream error - Can't process element in stream: {item}")

    def print_processors_stats(self) -> None:

        if not self.processors:
            print("No processors registered.")
            return

        for proc in self.processors:
            print(f"{type(proc).__name__}: total {len(proc.data_store)} items processed, "
            f"remaining {len(proc.data_store) - proc.index} on processor")


num = NumericProcessor()
text = TextProcessor()
log = LogProcessor()
stream = DataStream()

if __name__ == "__main__":
    print("=== Code Nexus - Data Stream ===")
    print("\nInitialize Data Stream...")
    print("== DataStream statistics ==")
    stream.print_processors_stats()
    print("\nRegistering Numeric Processor\n")
    stream.register_processor(NumericProcessor)
    data: list[typing.any] = ['Hello world', [3.14, -1, 2.71], [{'log_level': 'WARNING', 'log_message': 'Telnet access! Use ssh instead'}, {'log_level': 'INFO', 'log_message': 'User wil isconnected'}], 42, ['Hi', 'five']]
    print(f"Send first batch of data on stream: {data}")
    stream.process_stream(data)
    print("== DataStream statistics ==")
    stream.print_processors_stats()
    print("\nRegistering other data processors")
    stream.register_processor(TextProcessor)
    stream.register_processor(LogProcessor)
    print("Send the same batch again")
    stream.process_stream(data)
    print("== DataStream statistics ==")
    stream.print_processors_stats()
    print("\nConsume some elements from the data processors: Numeric 3, Text 2, Log 1")
    for proc in stream.processors:
        if isinstance(proc, NumericProcessor):
            for _ in range (0, 3):
                proc.output()
        elif isinstance(proc, TextProcessor):
            for _ in range (0, 2):
                proc.output()
        elif isinstance(proc, LogProcessor):
            for _ in range (0, 1):
                proc.output()
    print("== DataStream statistics ==")
    stream.print_processors_stats()