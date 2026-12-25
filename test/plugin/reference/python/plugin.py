#!/usr/bin/env python3
# Copyright 2026 Jeremy Hahn
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""A plugin written from the published contract, with no SDK of go-qrdb.

It uses two published files and nothing else of ours: the descriptor set
plugin.binpb, from which protobuf builds the messages of plugin.v1, and the
manifest's schema, which plugin.yaml follows.
"""

import os
import pathlib
import queue
import sys
import threading
import time
import traceback

import grpc
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

HERE = pathlib.Path(__file__).resolve().parent
CONTRACT = HERE.parents[3] / "sdk/go/proto/plugin/v1/plugin.binpb"
GREETER = HERE / "proto/greeter.binpb"

# gRPC status codes, as Result.code carries them.
INVALID_ARGUMENT, UNIMPLEMENTED, INTERNAL, UNAUTHENTICATED = 3, 12, 13, 16


def load(path):
    """Returns a function that gives the message class of a name in the file."""
    files = descriptor_pb2.FileDescriptorSet.FromString(path.read_bytes())
    pool = descriptor_pool.DescriptorPool()
    for file in files.file:
        pool.AddSerializedFile(file.SerializeToString())
    return lambda name: message_factory.GetMessageClass(pool.FindMessageTypeByName(name))


contract = load(CONTRACT)
ConnectRequest = contract("plugin.v1.ConnectRequest")
ConnectResponse = contract("plugin.v1.ConnectResponse")
AnswerRequest = contract("plugin.v1.AnswerRequest")
AnswerResponse = contract("plugin.v1.AnswerResponse")
Health = contract("plugin.v1.Health")
SERVING = Health.DESCRIPTOR.fields_by_name["state"].enum_type.values_by_name["HEALTH_STATE_SERVING"].number
REFUSALS = contract("plugin.v1.Refused").DESCRIPTOR.fields_by_name["reason"].enum_type.values_by_number
StringValue = load(GREETER)("google.protobuf.StringValue")


class CallError(Exception):
    """Ends a call with a gRPC status."""

    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


def greet_each(context, names):
    for name in names:
        if not name.value:
            raise CallError(INVALID_ARGUMENT, "the name is empty")
        yield StringValue(value=f"Hello, {name.value}, from {context.principal}")


# Both methods answer each request with one response, so one function does.
METHODS = {
    "/com.example.greeter.v1.GreeterService/Greet": greet_each,
    "/com.example.greeter.v1.GreeterService/GreetEach": greet_each,
}


def requests(stream):
    """Yields the call's request messages until the caller has sent its last."""
    for message in stream:
        kind = message.WhichOneof("message")
        if kind == "end_of_requests":
            return
        if kind != "payload":
            raise RuntimeError("the host sent a message this plugin does not know")
        yield StringValue.FromString(message.payload)


def answer(open_answer, call):
    """Runs one call on an Answer stream of its own."""
    out = queue.SimpleQueue()
    out.put(AnswerRequest(accept={"call_id": call.id}))
    stream = open_answer(iter(out.get, None))
    result = {}
    try:
        if not call.context.principal:
            raise CallError(UNAUTHENTICATED, "the call names no caller")
        method = METHODS.get(call.method)
        if method is None:
            raise CallError(UNIMPLEMENTED, f"no method {call.method}")
        for response in method(call.context, requests(stream)):
            out.put(AnswerRequest(payload=response.SerializeToString()))
    except CallError as err:
        result = {"code": err.code, "message": str(err)}
    except grpc.RpcError:
        out.put(None)  # the caller has gone, or its deadline has passed
        return
    except Exception:
        traceback.print_exc()
        result = {"code": INTERNAL, "message": "the plugin failed"}
    out.put(AnswerRequest(result=result))
    out.put(None)
    try:
        for _ in stream:  # until the host has read the result
            pass
    except grpc.RpcError:
        pass  # the caller has gone: nobody reads the result


def run(socket):
    """Takes the plugin through its life. Returns when the host stopped it."""
    with grpc.insecure_channel("unix:" + socket) as channel:
        connect = channel.stream_stream(
            "/plugin.v1.PluginService/Connect",
            request_serializer=ConnectRequest.SerializeToString,
            response_deserializer=ConnectResponse.FromString,
        )
        open_answer = channel.stream_stream(
            "/plugin.v1.PluginService/Answer",
            request_serializer=AnswerRequest.SerializeToString,
            response_deserializer=AnswerResponse.FromString,
        )
        out = queue.SimpleQueue()
        out.put(ConnectRequest(register={"manifest": (HERE / "plugin.yaml").read_bytes()}))
        calls = []
        stopped = False
        try:
            for message in connect(iter(out.get, None)):
                kind = message.WhichOneof("message")
                if kind == "registered":
                    out.put(ConnectRequest(ready={}))
                elif kind == "refused":
                    reason = REFUSALS.get(message.refused.reason)
                    raise SystemExit(f"refused: {reason.name if reason else 'unknown'}: {message.refused.detail}")
                elif kind == "health_check":
                    out.put(ConnectRequest(health={"id": message.health_check.id, "state": SERVING}))
                elif kind == "call":
                    calls = [thread for thread in calls if thread.is_alive()]
                    calls.append(threading.Thread(target=answer, args=(open_answer, message.call), daemon=True))
                    calls[-1].start()
                elif kind == "stop":
                    end = time.monotonic() + message.stop.grace.ToTimedelta().total_seconds()
                    for thread in calls:
                        thread.join(max(0, end - time.monotonic()))
                        if thread.is_alive():
                            raise SystemExit("a call outlived the grace")
                    out.put(ConnectRequest(stopped={}))
                    out.put(None)
                    stopped = True
                else:
                    raise SystemExit("the host sent a message this plugin does not know")
        finally:
            out.put(None)
        if not stopped:
            raise SystemExit("the host ended the connection without a stop")


if __name__ == "__main__":
    if "PLUGIN_SOCKET" not in os.environ:
        sys.exit("PLUGIN_SOCKET is not set: a host starts this plugin")
    run(os.environ["PLUGIN_SOCKET"])
