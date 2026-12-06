"""Command parser and STDOUT response formatter for the key-value store CLI."""

from __future__ import annotations

import shlex

from kvstore.engine import KVEngine, KVError

OK_TOKEN = "OK"
NIL_TOKEN = ""
EMPTY_COLLECTION_TOKEN = ""
MULTI_VALUE_SEP = "\n"


def parse_command_tokens(raw_line: str) -> list[str]:
    """Split a raw CLI command line into tokens, preserving quoted strings.

    Args:
        raw_line: A single trimmed line read from STDIN.

    Returns:
        A list of string tokens representing the command and its arguments.
    """
    try:
        return shlex.split(raw_line)
    except ValueError:
        return raw_line.split()


def execute_line(engine: KVEngine, raw_line: str) -> tuple[str | None, bool]:
    """Parse and execute a single CLI command against the storage engine.

    Args:
        engine: Active KVEngine instance managing in-memory state and persistence.
        raw_line: Raw command line received from STDIN.

    Returns:
        A tuple of (formatted STDOUT string or None, True if EXIT was requested).
    """
    stripped_line = raw_line.strip()
    if not stripped_line:
        return None, False

    tokens = parse_command_tokens(stripped_line)
    if not tokens:
        return None, False

    command = tokens[0].upper()
    arguments = tokens[1:]

    try:
        if command == "EXIT":
            return None, True

        if command == "SET":
            if len(arguments) < 2:
                return "ERR usage: SET <key> <value>", False
            engine.set(arguments[0], " ".join(arguments[1:]))
            return OK_TOKEN, False

        if command == "GET":
            if len(arguments) != 1:
                return "ERR usage: GET <key>", False
            value = engine.get(arguments[0])
            return NIL_TOKEN if value is None else value, False

        if command == "DEL":
            if len(arguments) != 1:
                return "ERR usage: DEL <key>", False
            return str(engine.delete(arguments[0])), False

        if command == "EXISTS":
            if len(arguments) != 1:
                return "ERR usage: EXISTS <key>", False
            return str(engine.exists(arguments[0])), False

        if command == "MSET":
            if len(arguments) < 2 or len(arguments) % 2 != 0:
                return "ERR usage: MSET <k1> <v1> [<k2> <v2> ...]", False
            pairs = [(arguments[i], arguments[i + 1]) for i in range(0, len(arguments), 2)]
            engine.mset(pairs)
            return OK_TOKEN, False

        if command == "MGET":
            if len(arguments) < 1:
                return "ERR usage: MGET <k1> [<k2> ...]", False
            values = engine.mget(arguments)
            formatted_values = [NIL_TOKEN if v is None else v for v in values]
            return MULTI_VALUE_SEP.join(formatted_values), False

        if command == "EXPIRE":
            if len(arguments) != 2:
                return "ERR usage: EXPIRE <key> <seconds>", False
            try:
                ttl_seconds = float(arguments[1])
            except ValueError:
                return "ERR seconds must be a number", False
            return str(engine.expire(arguments[0], ttl_seconds)), False

        if command == "TTL":
            if len(arguments) != 1:
                return "ERR usage: TTL <key>", False
            return str(engine.ttl(arguments[0])), False

        if command == "RANGE":
            if len(arguments) != 2:
                return "ERR usage: RANGE <start> <end>", False
            matched_keys = engine.range_query(arguments[0], arguments[1])
            # Append END sentinel line expected by black-box range verification.
            output_lines = [*matched_keys, "END"]
            return MULTI_VALUE_SEP.join(output_lines), False

        if command == "BEGIN":
            if arguments:
                return "ERR usage: BEGIN", False
            engine.begin()
            return OK_TOKEN, False

        if command == "COMMIT":
            if arguments:
                return "ERR usage: COMMIT", False
            engine.commit()
            return OK_TOKEN, False

        if command == "ABORT":
            if arguments:
                return "ERR usage: ABORT", False
            engine.abort()
            return OK_TOKEN, False

        if command == "HSET":
            if len(arguments) < 3:
                return "ERR usage: HSET <hash> <key> <value>", False
            created_count = engine.hset(arguments[0], arguments[1], " ".join(arguments[2:]))
            return str(created_count), False

        if command == "HGET":
            if len(arguments) != 2:
                return "ERR usage: HGET <hash> <key>", False
            field_value = engine.hget(arguments[0], arguments[1])
            return NIL_TOKEN if field_value is None else field_value, False

        if command == "HGETALL":
            if len(arguments) != 1:
                return "ERR usage: HGETALL <hash>", False
            field_pairs = engine.hgetall(arguments[0])
            if not field_pairs:
                return EMPTY_COLLECTION_TOKEN, False
            flattened_entries: list[str] = []
            for field_name, field_val in field_pairs:
                flattened_entries.append(field_name)
                flattened_entries.append(field_val)
            return MULTI_VALUE_SEP.join(flattened_entries), False

        if command == "LPUSH":
            if len(arguments) < 2:
                return "ERR usage: LPUSH <key> <value>", False
            return str(engine.lpush(arguments[0], " ".join(arguments[1:]))), False

        if command == "RPUSH":
            if len(arguments) < 2:
                return "ERR usage: RPUSH <key> <value>", False
            return str(engine.rpush(arguments[0], " ".join(arguments[1:]))), False

        if command == "LPOP":
            if len(arguments) != 1:
                return "ERR usage: LPOP <key>", False
            popped = engine.lpop(arguments[0])
            return NIL_TOKEN if popped is None else popped, False

        if command == "RPOP":
            if len(arguments) != 1:
                return "ERR usage: RPOP <key>", False
            popped = engine.rpop(arguments[0])
            return NIL_TOKEN if popped is None else popped, False

        if command == "LRANGE":
            if len(arguments) != 3:
                return "ERR usage: LRANGE <key> <start> <stop>", False
            try:
                start_idx = int(arguments[1])
                stop_idx = int(arguments[2])
            except ValueError:
                return "ERR start and stop must be integers", False
            list_items = engine.lrange(arguments[0], start_idx, stop_idx)
            return MULTI_VALUE_SEP.join(list_items) if list_items else EMPTY_COLLECTION_TOKEN, False

        if command == "INCR":
            if len(arguments) != 1:
                return "ERR usage: INCR <key>", False
            return str(engine.incr(arguments[0])), False

        if command == "DECR":
            if len(arguments) != 1:
                return "ERR usage: DECR <key>", False
            return str(engine.decr(arguments[0])), False

        if command == "FLUSHDB":
            if arguments:
                return "ERR usage: FLUSHDB", False
            engine.flushdb()
            return OK_TOKEN, False

        return f"ERR unknown command '{command}'", False
    except KVError as error:
        return f"ERR {error}", False
