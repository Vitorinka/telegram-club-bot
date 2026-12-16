import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from aiogram.fsm.storage.memory import MemoryStorage
from aiogram.methods import SendMessage, SendPhoto, SendVideo

from tests.test_aiogram3_bootstrap import import_main


RICH = {"blocks": [
    {"type": "paragraph", "text": ["🎁 ", {"type": "bold", "text": "NEWME27"}]},
    {"type": "blockquote", "blocks": [
        {"type": "paragraph", "text": {"type": "italic", "text": "Забота <&> 204 €"}},
    ]},
    {"type": "list", "items": [
        {"label": "1.", "blocks": [{"type": "paragraph", "text": "Выберите тариф"}]},
        {"label": "2.", "blocks": [{"type": "paragraph", "text": "Оплатите"}]},
    ]},
]}


class BroadcastTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.m = import_main()
        self.storage = MemoryStorage()
        storage = patch.object(self.m.dp.fsm, "storage", self.storage)
        storage.start()
        self.addCleanup(storage.stop)
        transport = patch.object(type(self.m.bot), "__call__", new_callable=AsyncMock)
        self.api = transport.start()
        self.addCleanup(transport.stop)
        self.api.return_value = SimpleNamespace(message_id=55)
        self.uid = min(self.m.ADMIN_IDS)
        self.state = self.m.dp.fsm.get_context(bot=self.m.bot, user_id=self.uid, chat_id=self.uid)
        self.seq = 0

    async def feed(self, **content):
        self.seq += 1
        raw = {"update_id": self.seq, "message": {
            "message_id": self.seq, "date": 1700000000,
            "from": {"id": self.uid, "is_bot": False, "first_name": "Admin"},
            "chat": {"id": self.uid, "type": "private"}, **content,
        }}
        self.api.reset_mock()
        await self.m.dp.feed_raw_update(self.m.bot, raw)
        self.api.assert_awaited_once()
        return self.api.await_args.args[0]

    async def media(self, video=False):
        await self.feed(text="/promo_trial")
        file = dict(file_id="example", file_unique_id="unique", width=42, height=42)
        if video:
            await self.feed(video=dict(file, duration=5))
        else:
            await self.feed(photo=[file])
        self.assertEqual(await self.state.get_state(), "PromoStates:waiting_for_text")
        self.assertEqual((await self.state.get_data())["file_id"], "example")

    async def test_rich_quote_and_list_preview_and_confirm(self):
        await self.media()
        preview = await self.feed(rich_message=RICH)
        self.assertIsInstance(preview, SendPhoto)
        self.assertEqual(preview.caption, "🎁 NEWME27\nЗабота <&> 204 €\n1. Выберите тариф\n2. Оплатите")
        entities = {e.type: e.extract_from(preview.caption) for e in preview.caption_entities}
        self.assertEqual(entities, {"bold": "NEWME27", "italic": "Забота <&> 204 €", "blockquote": "Забота <&> 204 €"})
        self.assertIsNone(preview.parse_mode)
        json.dumps(await self.state.get_data())

    async def test_text_entities_and_exact_code_are_not_intercepted(self):
        await self.media()
        with patch.object(self.m, "newme_campaign", side_effect=AssertionError):
            preview = await self.feed(text="NEWME27")
            self.assertEqual(preview.caption, "NEWME27")
            preview = await self.feed(text="🎁 NEWME27 204 €", entities=[
                {"type": "bold", "offset": 3, "length": 7},
                {"type": "blockquote", "offset": 0, "length": 16},
            ])
        self.assertEqual(preview.caption_entities[0].extract_from(preview.caption), "NEWME27")
        self.assertEqual(preview.caption_entities[1].type, "blockquote")

    async def test_video_visible_limit_and_retry(self):
        await self.media(video=True)
        msg = await self.feed(text="я" * 1025)
        self.assertIn("1024", msg.text)
        self.assertIn("1025", msg.text)
        preview = await self.feed(text="&" * 1024, entities=[{"type": "italic", "offset": 0, "length": 1024}])
        self.assertIsInstance(preview, SendVideo)
        self.assertEqual(preview.caption, "&" * 1024)
        self.assertEqual(preview.caption_entities[0].length, 1024)

    async def test_unsupported_content_gets_reply_and_keeps_photo(self):
        await self.media()
        msg = await self.feed(location={"latitude": 51, "longitude": 10})
        self.assertIn("текст", msg.text)
        self.assertEqual((await self.feed(text="Без оформления")).caption, "Без оформления")

    async def test_missing_media_and_preview_error_are_explained(self):
        await self.media()
        self.api.side_effect = [RuntimeError("test"), SimpleNamespace(message_id=56)]
        await self.m.promo_get_text(self.m.types.Message.model_validate({
            "message_id": 88, "date": 1700000000, "text": "Привет",
            "from": {"id": self.uid, "is_bot": False, "first_name": "Admin"},
            "chat": {"id": self.uid, "type": "private"},
        }).as_(self.m.bot), self.state)
        self.assertIn("предпросмотр", self.api.await_args.args[0].text)
        self.assertNotIn("preview", await self.state.get_data())
        self.api.side_effect = None
        await self.state.set_data({})
        self.assertIn("/promo_trial", (await self.feed(text="Привет")).text)

    async def test_text_only_confirmed_broadcast(self):
        for formatted in (True, False):
            db = Mock()
            db.cursor.return_value.fetchall.return_value = [(77,)]
            entities = [{"type": "bot_command", "offset": 0, "length": 10}]
            if formatted:
                entities.append({"type": "italic", "offset": 14, "length": 7})
            with patch.object(self.m, "get_db_conn", return_value=db), patch.object(
                self.m, "make_action_request", return_value="request",
            ) as request:
                preview = await self.feed(text="/broadcast 🎁 NEWME27", entities=entities)
            self.assertIsInstance(preview, SendMessage)
            payload = json.loads(json.dumps(request.call_args.args[3]))
            self.assertEqual(payload["text"], "🎁 NEWME27")
            with patch.object(self.m.bot, "send_message", new_callable=AsyncMock) as send:
                await self.m.execute_confirmed_broadcast(payload)
            send.assert_awaited_once()
            self.assertEqual(send.await_args.args, (77, "🎁 NEWME27"))
            if formatted:
                entity, = send.await_args.kwargs["entities"]
                self.assertEqual(entity.type, "italic")
                self.assertEqual(entity.extract_from(payload["text"]), "NEWME27")
            else:
                self.assertFalse(send.await_args.kwargs.get("entities"))
