"""Web О5.1–О5.2: шлюз надсилає сповіщення лише з'єднанням потрібного користувача; вихід (session.closed)
закриває з'єднання цієї сесії кодом 1008; завершення шлюзу — кодом 1012."""

import asyncio
import json
import unittest

from dispatch.services.gateway_hub import Connection, Hub


class FakeSocket:
    def __init__(self):
        self.sent, self.closed = [], None

    async def send_text(self, text):
        self.sent.append(json.loads(text))

    async def close(self, code, reason=""):
        self.closed = code


def note(user, position):
    return {"kind": "notification", "user_id": user, "position": position, "type": "team.on_way", "data": {}}


class HubTest(unittest.TestCase):
    def test_delivery_logout_and_restart(self):
        async def scenario():
            hub = Hub()
            a1, a2, b1 = FakeSocket(), FakeSocket(), FakeSocket()
            hub.add(Connection(a1, "u1", "s1"))
            hub.add(Connection(a2, "u1", "s2"))
            hub.add(Connection(b1, "u2", "s3"))
            await hub.on_message(note("u1", 7))
            self.assertEqual([m["position"] for m in a1.sent + a2.sent], [7, 7])
            self.assertEqual(b1.sent, [])
            await hub.on_message({"kind": "session.closed", "user_id": "u1", "session_id": "s1"})
            self.assertEqual((a1.closed, a2.closed), (1008, None))
            await hub.close_all(1012, pause_s=0)
            self.assertEqual((a2.closed, b1.closed, hub.count()), (1012, 1012, 0))

        asyncio.run(scenario())


if __name__ == "__main__":
    unittest.main()
