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

    def output_pipeline(self, nb: int, plugin: ExportPlugin) -> None:
        for proc in self.processors:
            collected_data = []
            for _ in range(nb):
                if proc.index < len(proc.data_store):
                    collected_data.append(proc.output())
            if collected_data:
                plugin.process_output(collected_data)

class ExportPlugin(typing.Protocol):
    def process_output(self, data: list[tuple[int, str]]) -> None:
        pass

class CSV:
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        print("CSV Output:")
        for idx, val in data:
            if (idx != len(data) - 1):
                print(val, end=",")
            else:
                print(val)




class JSON:
    def process_output(self, data: List[Tuple[int, str]]) -> None:
        print("JSON Output:")
        json_dict: list[typing.Any] = {}
        for idx, value in data:
            json_dict[f"item_{idx}"] = value

        items = [f'"{key}": "{val}"' for key, val in json_dict.items()]
        json_output = "{" + ", ".join(items) + "}"
        print(json_output)

num = NumericProcessor()
text = TextProcessor()
log = LogProcessor()
stream = DataStream()

if __name__ == "__main__":
    print("=== Code Nexus - Data Stream ===")
    print("\nInitialize Data Stream...")

    print("== DataStream statistics ==")

    stream.print_processors_stats()

    print("\nRegistering Processors\n")

    stream.register_processor(NumericProcessor)
    stream.register_processor(TextProcessor)
    stream.register_processor(LogProcessor)

    data: list[typing.any] = ['Hello world', [3.14, -1, 2.71], [{'log_level': 'WARNING', 'log_message': 'Telnet access! Use ssh instead'}, {'log_level': 'INFO', 'log_message': 'User wil isconnected'}], 42, ['Hi', 'five']]
    print(f"Send first batch of data on stream: {data}")

    stream.process_stream(data)

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nSend 3 processed data from each processor to a CSV plugin:")
    stream.output_pipeline(3, CSV())

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()

    data = [21, ['I love AI', 'LLMs are wonderful', 'Stay healthy'], [{'log_level': 'ERROR', 'log_message': '500 server crash'}, {'log_level': 'NOTICE', 'log_message': 'Certificateexpires in 10 days'}], [32, 42, 64, 84, 128, 168], 'World hello']
    print(f"\nSend another batch of data: {data}")
    stream.process_stream(data)

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()

    print("\nSend 5 processed data from each processor to a JSON plugin:")
    stream.output_pipeline(5, JSON())

    print("\n== DataStream statistics ==")
    stream.print_processors_stats()