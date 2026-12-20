import asyncio

import pytest

from rstream import schema
from rstream.connection import Connection, ConnectionClosed
from rstream.encoding import encode_frame

pytestmark = pytest.mark.asyncio


async def test_read_frame_returns_a_frame_that_arrives_with_the_close() -> None:
    frame = schema.Heartbeat()

    async def answer_and_close(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.write(encode_frame(frame))
        writer.close()
        await writer.wait_closed()

    server = await asyncio.start_server(answer_and_close, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    async with server:
        conn = Connection("127.0.0.1", port)
        await conn.open()
        # the frame and the end of the stream are both in the reader before the first read
        await asyncio.sleep(0.1)

        assert await conn.read_frame() == frame
        with pytest.raises(ConnectionClosed):
            await conn.read_frame()
        await conn.close()
