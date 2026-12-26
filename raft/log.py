import json
from dataclasses import dataclass
from functools import cached_property
from typing import Any, Optional


@dataclass(frozen=True)
class LogEntry:
    term: int
    command: Any  # любое JSON-значение; None служебная no-op запись лидера

    @cached_property
    def size(self) -> int:
        """Примерный размер команды в AppendEntries, байт."""
        return len(json.dumps(self.command))

    def to_dict(self) -> dict:
        return {"term": self.term, "command": self.command}

    @classmethod
    def from_dict(cls, data: dict) -> "LogEntry":
        return cls(term=data["term"], command=data.get("command"))


class RaftLog:
    def __init__(self) -> None:
        self._entries: list[LogEntry] = []

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def last_index(self) -> int:
        return len(self._entries)

    @property
    def last_term(self) -> int:
        return self._entries[-1].term if self._entries else 0

    def term_at(self, index: int) -> Optional[int]:
        """Терм записи по индексу; 0 для индекса 0; None, если записи нет."""
        if index == 0:
            return 0
        if 1 <= index <= len(self._entries):
            return self._entries[index - 1].term
        return None

    def get(self, index: int) -> LogEntry:
        if not 1 <= index <= len(self._entries):
            raise IndexError(index)
        return self._entries[index - 1]

    def append(self, entry: LogEntry) -> int:
        self._entries.append(entry)
        return len(self._entries)

    def entries_from(self, index: int, limit: Optional[int] = None,
                     max_bytes: Optional[int] = None) -> list[LogEntry]:
        """Записи начиная с index (включительно): не больше limit штук и max_bytes байт, но хотя бы одна."""
        start = max(index, 1) - 1
        end = None if limit is None else start + limit
        entries = self._entries[start:end]
        if max_bytes is not None:
            total = 0
            for i, entry in enumerate(entries):
                total += entry.size
                if i > 0 and total > max_bytes:
                    return entries[:i]
        return entries

    def matches(self, prev_index: int, prev_term: int) -> bool:
        """Проверка согласованности AppendEntries"""
        return self.term_at(prev_index) == prev_term

    def merge(self, prev_index: int, entries: list[LogEntry]) -> bool:
        """Вливает записи лидера после prev_index"""
        truncated = False
        for offset, entry in enumerate(entries):
            index = prev_index + 1 + offset
            existing = self.term_at(index)
            if existing == entry.term:
                continue
            if existing is not None:
                del self._entries[index - 1:]
                truncated = True
            self._entries.extend(entries[offset:])
            break
        return truncated

    def first_index_of_term(self, index: int) -> int:
        """Первый индекс непрерывного блока записей с тем же термом, что и у index."""
        term = self.term_at(index)
        while index > 1 and self.term_at(index - 1) == term:
            index -= 1
        return index

    def candidate_is_up_to_date(self, last_index: int, last_term: int) -> bool:
        """Лог кандидата не отстаёт от нашего."""
        if last_term != self.last_term:
            return last_term > self.last_term
        return last_index >= self.last_index

    def to_list(self) -> list[dict]:
        return [{"index": i, **e.to_dict()} for i, e in enumerate(self._entries, start=1)]
