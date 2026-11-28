# Copyright 2024 Data Quality Framework Contributors
# SPDX-License-Identifier: Apache-2.0

"""The JVM's way back into this process.

PySpark's JVM calls Python back -- a stream's ``foreachBatch`` callback, a
query listener, an assertion a library evaluates -- through a server Python
listens on, at a port the JVM is told of when PySpark starts it
(``pyspark.java_gateway.ensure_callback_server_started``). A library that
starts that server itself, and does not tell the JVM, leaves two things
undone: the JVM cannot call Python on a thread of its own, and -- since
such a server is not PySpark's, with its daemon thread -- a job does not
end when its work is done. pydeequ does, for every check that takes a
Python function.

:func:`ensure_the_jvm_can_call_python` makes sure the JVM is told where
Python listens, whoever started the server. Nothing is imported until it
is asked for: this module imports with no extra installed, and does its
work only where a Spark session is.
"""


def ensure_the_jvm_can_call_python(context=None) -> None:
    """Make sure the JVM can call this process back, whoever started its callback server.

    Args:
        context: the ``SparkContext`` whose JVM is to call back: the active
            one's when none is given. Without one -- no Spark here, or Spark
            Connect, which has no JVM of its own -- there is nothing to do.

    A session is in one of four states, and each is given what it lacks:

    * No server is listening: PySpark's own start, which starts one on a
      free port and tells the JVM.
    * One is listening, and the JVM is told its port: nothing.
    * One is listening, and the JVM is told another port (pydeequ started
      it): the JVM is told the port it listens on.
    * A server was started and has been shut down: a new one, PySpark's way.

    A server that is listening is never shut down: closing a connection the
    JVM still holds does not return. So one that another library started
    before this was asked is kept as it is -- pydeequ's runs on a thread
    that is not a daemon, and a job does not end while it does. The kernel
    asks before it hands such a library a function, which leaves it
    nothing to start.
    """
    if context is None:
        try:
            from pyspark import SparkContext
        except ImportError:
            return
        context = getattr(SparkContext, "_active_spark_context", None)
    gateway = getattr(context, "_gateway", None)
    if gateway is None:
        return
    # Read from the dictionary: an attribute the gateway does not hold is
    # looked up on the JVM, as PySpark's own helper notes.
    server = gateway.__dict__.get("_callback_server")
    if server is None or getattr(server, "is_shutdown", False):
        from pyspark.java_gateway import ensure_callback_server_started

        gateway._callback_server = None
        ensure_callback_server_started(gateway)
        return
    from py4j.java_gateway import JavaObject

    try:
        listening = server.get_listening_port()
    except AttributeError:
        # Another thread is starting it: the server is there, its port is
        # not yet. That start ends by telling the JVM, as PySpark's does;
        # or the next call here tells it.
        return
    # The two calls PySpark's own start ends with: the JVM's gateway server,
    # and its client for Python told where Python listens.
    gateway_server = JavaObject("GATEWAY_SERVER", gateway._gateway_client)
    client = gateway_server.getCallbackClient()
    if client.getPort() != listening:
        gateway_server.resetCallbackClient(client.getAddress(), listening)
    # What PySpark records of a server it started.
    server.port = listening
    gateway._python_proxy_port = listening
