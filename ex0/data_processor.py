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


num = NumericProcessor()
text = TextProcessor()
log = LogProcessor()

if __name__ == "__main__":
    print("=== Code Nexus - Data Processor ===\n")
    print("Testing Numeric Processor...")
    print(f"Trying to validate input '42': {num.validate(42)}")
    print(f"Trying to validate input 'Hello': {num.validate('Hello')}")
    print("Test invalid ingestion of string 'foo' without prior validation:")
    num.ingest('foo')
    num_list: list[int] = [1, 2, 3, 4, 5]
    print(f"Processing data: {num_list}")
    num.ingest(num_list)
    print("Extracting 3 values...")
    for i in range(0, 3):
        result: tuple[int, str] = num.output()
        print(f"Numeric value {result[0]}: {result[1]}")

    print("\nTesting Text Processor...")
    print(f"Trying to validate input '42': {text.validate(42)}")
    text_list: list[str] = ['Hello', 'Nexus', 'World']
    print(f"Processing data: {text_list}")
    text.ingest(text_list)
    print("Extracting 1 value...")
    result = text.output()
    print(f"Text value {result[0]}: {result[1]}")

    print("\nTesting Log Processor...")
    print(f"Trying to validate input 'Hello': {log.validate('Hello')}")
    dict_list: list[dict[str, str]] = [{"log_level": "NOTICE", 'log_message':
                                       'Connection to server'},
                                       {'log_level': 'ERROR', 'log_message':
                                       'Unauthorized access!!'}]
    print(f"Processing data: {dict_list}")
    log.ingest(dict_list)
    print("Extracting 2 values...")
    i = 0
    while i < 2:
        result = log.output()
        print(f"Log entry {result[0]}: {result[1]}")
        i += 1
