# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The session's callback server made whole: every state a session can be in.

PySpark's JVM calls Python back through a server Python listens on, at a
port the JVM is told of when PySpark starts it. pydeequ starts the same
server itself and never tells the JVM. What is measured here is
``ensure_the_jvm_can_call_python``'s: what it does in each state, with stand-ins for
the gateway, for the JVM and for PySpark's own start. That it holds on a
real session is ``test_deequ_session.py``'s.
"""

import sys
from types import SimpleNamespace

import pytest

java_gateway = pytest.importorskip("py4j.java_gateway")
pyspark = pytest.importorskip("pyspark")
pyspark_gateway = pytest.importorskip("pyspark.java_gateway")

from dq.spark_callbacks import ensure_the_jvm_can_call_python  # noqa: E402

#: The port the JVM is told by default, where nothing listens.
UNTOLD = 25334


class Server:
    """A stand-in for the callback server: whether it listens, and where."""

    def __init__(self, listening=None, shutdown=False, starting=False):
        self.port = 0
        self.is_shutdown = shutdown
        if not starting:
            self._listening = listening

    def get_listening_port(self):
        # py4j puts the server on the gateway before it listens: while
        # another thread is still starting it, the port is not there yet.
        return self._listening


class JVM:
    """A stand-in for the JVM's gateway server: the port it is told Python listens on."""

    address = "127.0.0.1"

    def __init__(self, told=UNTOLD):
        self.told = told
        self.tellings = []

    def getCallbackClient(self):
        return self

    def getAddress(self):
        return self.address

    def getPort(self):
        return self.told

    def resetCallbackClient(self, address, port):
        self.tellings.append(port)
        self.told = port


class Gateway:
    """A stand-in for the gateway PySpark's start, and pydeequ, deal with."""

    def __init__(self, server=None):
        self._gateway_client = object()
        self._callback_server = server
        self._python_proxy_port = UNTOLD


@pytest.fixture
def session(monkeypatch):
    """A session whose gateway, JVM and PySpark start are stand-ins.

    ``started`` gets ``(gateway, the server it held)`` for each time
    PySpark's own start is asked for; the stand-in starts a server on one
    port and tells the JVM, as PySpark's does.
    """
    jvm, gateway, started = JVM(), Gateway(), []

    def pyspark_starts(gw):
        started.append((gw, gw._callback_server))
        gw._callback_server = Server(listening=61000)
        jvm.resetCallbackClient(jvm.getAddress(), 61000)

    monkeypatch.setattr(java_gateway, "JavaObject", lambda target, client: jvm)
    monkeypatch.setattr(
        pyspark_gateway, "ensure_callback_server_started", pyspark_starts
    )
    monkeypatch.setattr(
        pyspark.SparkContext, "_active_spark_context", SimpleNamespace(_gateway=gateway)
    )
    return SimpleNamespace(jvm=jvm, gateway=gateway, started=started)


def test_without_a_session_there_is_nothing_to_do(session, monkeypatch):
    monkeypatch.setattr(pyspark.SparkContext, "_active_spark_context", None)
    ensure_the_jvm_can_call_python()
    assert (session.started, session.jvm.tellings) == ([], [])


def test_without_a_jvm_of_its_own_there_is_nothing_to_do(session):
    """Spark Connect: a session, and no gateway for the JVM to be told through."""
    ensure_the_jvm_can_call_python(SimpleNamespace(_gateway=None))
    assert (session.started, session.jvm.tellings) == ([], [])


def test_without_spark_installed_nothing_is_done(monkeypatch):
    monkeypatch.setitem(sys.modules, "pyspark", None)
    ensure_the_jvm_can_call_python()  # does not raise: there is no JVM to call back


@pytest.mark.parametrize(
    "server",
    [None, Server(listening=61000, shutdown=True)],
    ids=["none-is-listening", "one-was-shut-down"],
)
def test_where_nothing_listens_pyspark_s_own_start_is_asked_for(session, server):
    session.gateway._callback_server = server
    ensure_the_jvm_can_call_python()
    # Asked with the gateway, holding no server -- a shut-down one is let go.
    assert session.started == [(session.gateway, None)]
    assert session.gateway._callback_server is not server
    # Told by PySpark's start alone: nothing of this module's.
    assert session.jvm.tellings == [61000]


def test_a_told_session_is_left_alone(session):
    session.gateway._callback_server = Server(listening=61000)
    session.jvm.told = 61000
    ensure_the_jvm_can_call_python()
    assert (session.started, session.jvm.tellings) == ([], [])


def test_a_server_another_thread_is_still_starting_is_left_to_it(session):
    """Two rules may start at once on a session with no server: the second
    finds the first's server, put on the gateway, not listening yet."""
    server = Server(starting=True)
    session.gateway._callback_server = server
    ensure_the_jvm_can_call_python()
    assert (session.started, session.jvm.tellings) == ([], [])
    assert session.gateway._callback_server is server


def test_a_server_the_jvm_is_not_told_of_is_told(session):
    """pydeequ's doing: a server listening, and the JVM still at its default."""
    server = Server(listening=62315)
    session.gateway._callback_server = server
    ensure_the_jvm_can_call_python()
    assert session.jvm.tellings == [62315]
    # A server that listens is kept, never replaced.
    assert session.started == [] and session.gateway._callback_server is server
    # And what PySpark records of a server it started is true of this one.
    assert (session.jvm.told, server.port, session.gateway._python_proxy_port) == (
        62315,
    ) * 3


def test_the_active_session_is_the_one_made_whole(session, monkeypatch):
    other = Gateway(Server(listening=62315))
    monkeypatch.setattr(
        pyspark.SparkContext, "_active_spark_context", SimpleNamespace(_gateway=other)
    )
    ensure_the_jvm_can_call_python()
    assert (session.jvm.told, other._python_proxy_port) == (62315, 62315)
    assert session.gateway._python_proxy_port == UNTOLD  # not it
