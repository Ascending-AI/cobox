"""Check recovery commands in user-facing messages with the CLI grammar."""

import re
import shlex

import pytest

from cobox.cli import parser


def assert_commands_parse(message):
    commands = [
        command
        for part in message.split(" && ")
        for command in re.findall(r"(?:^|[:`\n]\s*|\b(?:run|or|with)\s+)(cobox [^;,\n\]`]+)", part)
    ]
    assert commands, message
    for command in commands:
        argv = shlex.split(command.removesuffix(" ..."))
        if argv[1:] == ["--help"]:
            with pytest.raises(SystemExit) as result:
                parser().parse_args(argv[1:])
            assert result.value.code == 0
        else:
            parser().parse_args(argv[1:])
