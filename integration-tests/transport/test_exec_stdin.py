# -*- coding=utf-8 -*-
import copy

import pytest

from zettarepl.transport.create import create_transport
from zettarepl.utils.test import transports


@pytest.mark.parametrize("transport", transports(False))
@pytest.mark.parametrize("size", [0, 5, 1000000])
def test__exec_stdin(transport, size):
    transport_inst = create_transport(copy.deepcopy(transport))
    shell = transport_inst.shell(transport_inst)

    assert shell.exec(["wc", "-c"], stdin=b"0" * size) == f"{size}\n"
