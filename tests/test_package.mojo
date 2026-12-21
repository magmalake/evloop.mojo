"""The package-level imports a consumer writes."""

from std.testing import TestSuite, assert_equal

from evloop import Executor, Future, Poll, Sleep, Timeout, block_on, join_all  # noqa: unused-import
from evloop.net import ConnectHost, Resolve, SocketAddr, TcpListener  # noqa: unused-import


def test_public_names_import() raises:
    _ = block_on(Sleep(1))
    assert_equal(len(block_on(Resolve("127.0.0.1"))), 1)


def main() raises:
    TestSuite.discover_tests[__functions_in_module()]().run()
