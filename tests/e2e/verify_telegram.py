"""Exercise Telegram updates through PTB and an isolated HTTP Bot API fixture."""

import argparse
import asyncio
import hashlib
import json
import logging
import os
import subprocess
import sys
import tempfile
import threading
from copy import deepcopy
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from ruamel.yaml import YAML
from telegram import Update

from telegram_worker import build_application


CHAT = -1001234567890
NOW = 1793952000


class Evidence(logging.Handler):
    def __init__(self):
        super().__init__()
        self.reports = []
        self.private_chats = []

    def emit(self, record):
        if hasattr(record, "detection"):
            self.reports.append(record.detection)
        if hasattr(record, "private_chat_id"):
            self.private_chats.append(record.private_chat_id)


async def verify():
    calls = []
    state = {"admins": [11], "bio": "DM me for help", "profile_error": False, "admin_error": False,
             "alert_error": False, "invalid_token": False, "group_access_error": False}

    class API(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            method = self.path.rsplit("/", 1)[-1]
            body = self.rfile.read(int(self.headers.get("Content-Length", 0))).decode()
            params = {key: values[0] for key, values in parse_qs(body).items()}
            if "application/json" in self.headers.get("Content-Type", ""):
                params = json.loads(body)
            calls.append((method, params))
            status = 200
            if method == "getMe":
                result = {"id": 123, "first_name": "Antiscam", "is_bot": True, "username": "TestBot"}
                status = 401 if state["invalid_token"] else 200
            elif method == "getChatAdministrators":
                result = [member(uid, "administrator") for uid in state["admins"]]
                status = 400 if state["admin_error"] else 200
            elif method == "getChat":
                uid = int(params["chat_id"])
                result = {"id": uid, "type": "private", "first_name": "Alice", "accent_color_id": 1,
                          "max_reaction_count": 1, "accepted_gift_types": {
                              "unlimited_gifts": False, "limited_gifts": False, "unique_gifts": False,
                              "premium_subscription": False, "gifts_from_channels": False}}
                if state["bio"] is not None:
                    result["bio"] = state["bio"]
                status = 400 if state["profile_error"] or (uid < 0 and state["group_access_error"]) else 200
            elif method == "sendMessage":
                result = {"message_id": 999, "date": NOW,
                          "chat": {"id": int(params["chat_id"]), "type": "supergroup", "title": "Alerts"},
                          "text": params["text"]}
                status = 400 if state["alert_error"] else 200
            else:
                result = False
                status = 400
            payload = {"ok": True, "result": result} if status == 200 else {
                "ok": False, "error_code": status, "description": "Not accessible"}
            data = json.dumps(payload).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    def user(uid, name="Alice", bot=False):
        return {"id": uid, "first_name": name, "is_bot": bot}

    def member(uid, status):
        data = {"status": status, "user": user(uid)}
        if status == "administrator":
            data.update({key: False for key in [
                "can_be_edited", "is_anonymous", "can_manage_chat", "can_delete_messages",
                "can_manage_video_chats", "can_restrict_members", "can_promote_members",
                "can_change_info", "can_invite_users", "can_post_stories", "can_edit_stories", "can_delete_stories",
            ]})
        return data

    server = ThreadingHTTPServer(("127.0.0.1", 0), API)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    recorder = Evidence()
    log = logging.getLogger("antiscam.telegram")
    log.addHandler(recorder)
    log.setLevel(logging.INFO)
    yaml = YAML()
    with tempfile.TemporaryDirectory() as folder:
        root = Path(folder)
        groups = root / "groups"
        groups.mkdir()
        config = {
            "chat_id": CHAT, "name": "Flex", "enabled": True, "use_global_keywords": True,
            "record_events": True,
            "whitelisted_user_ids": [12],
            "screening": {"bio_cache_seconds": 300},
            "keywords": {"bio_and_message_keywords": {
                "simple_keywords": ["dm me", "marketing manager"],
                "regex_patterns": [r"https?://\S+"],
                "whitelisted_domains_regex": [r"flex\.example"]}},
        }
        path = groups / "flex.yaml"
        global_path = root / "global.yaml"

        def save():
            with path.open("w") as stream:
                yaml.dump(config, stream)

        save()
        with global_path.open("w") as stream:
            yaml.dump({"global_keywords": {"username_keywords": {"substring": ["impersonator"]}}}, stream)
        app = build_application("123:TEST", config_dir=groups, global_config=global_path,
                                base_url=f"http://127.0.0.1:{server.server_port}/bot", record_dir=root / "records")
        errors = []

        async def capture_error(update, context):
            errors.append(context.error)

        app.add_error_handler(capture_error)
        await app.initialize()
        sequence = 0

        async def feed(uid=21, text="hello", *, event="message", chat=CHAT, chat_type="supergroup",
                       chat_username=None, name="Alice", **fields):
            nonlocal sequence
            sequence += 1
            message = {"message_id": sequence, "date": NOW + sequence, "chat": {
                "id": chat, "type": chat_type, "title": "Flex"}, "from": user(uid, name), **fields}
            if chat_username:
                message["chat"]["username"] = chat_username
            if text is not None:
                message["text"] = text
            before = len(recorder.reports)
            await app.process_update(Update.de_json({"update_id": sequence, event: message}, app.bot))
            if errors:
                raise errors.pop(0)
            return recorder.reports[before:]

        async def membership(uid, old, new):
            nonlocal sequence
            sequence += 1
            await app.process_update(Update.de_json({"update_id": sequence, "chat_member": {
                "chat": {"id": CHAT, "type": "supergroup", "title": "Flex"}, "from": user(11),
                "date": NOW + sequence,
                "old_chat_member": member(uid, old), "new_chat_member": member(uid, new),
            }}, app.bot))
            if errors:
                raise errors.pop(0)

        try:
            assert not await feed(chat=-100999)
            assert not calls[1:], "Unconfigured groups must not trigger API reads"
            assert not await feed(uid=43, chat=43, chat_type="private", text="/start private-body-not-for-logs")
            assert recorder.private_chats == [43]
            assert not calls[1:], "Private onboarding must not send replies or fetch profiles"
            original_config = deepcopy(config)
            recording_config = deepcopy(config)
            config.update({"use_global_keywords": False, "keywords": {},
                           "screening": {"names": False, "bios": False, "custom_emoji_threshold": 10}})
            save()

            async def emoji_post(count, *, ordinary=0, caption=False, **options):
                text = "😀" * (count + ordinary)
                entities = [{"type": "custom_emoji", "offset": index * 2, "length": 2,
                             "custom_emoji_id": "123"} for index in range(count)]
                if caption:
                    return await feed(text=None, caption=text, caption_entities=entities, photo=[{
                        "file_id": "fake", "file_unique_id": "fake", "width": 100, "height": 100}], **options)
                return await feed(text=text, entities=entities, **options)

            assert not await emoji_post(9)
            report = (await emoji_post(10))[0]
            assert report["custom_emoji_count"] == 10 and report["mode"] == "observe"
            assert "Custom-emoji saturation" in report["matches"]["message"][0]
            assert report["evidence"]["message"] == "😀" * 10
            assert {"emojicustom", "text"} <= set(report["message_types"])
            assert report["message_link"].startswith("https://t.me/c/1234567890/")
            assert (await emoji_post(11))[0]["custom_emoji_count"] == 11
            assert not await emoji_post(0, ordinary=100)
            assert not await emoji_post(1, ordinary=100)
            assert (await emoji_post(10, caption=True))[0]["custom_emoji_count"] == 10
            assert (await emoji_post(10, event="edited_message"))[0]["event"] == "edit"
            assert not await emoji_post(10, uid=11)
            assert not await emoji_post(10, uid=12)
            assert not await emoji_post(10, uid=88, **{"from": user(88, bot=True)})
            assert not await emoji_post(10, sender_chat={"id": CHAT, "type": "supergroup", "title": "Flex"})
            config["screening"]["edits"] = False
            save()
            assert not await emoji_post(10, event="edited_message")
            config["screening"]["messages"] = False
            save()
            assert not await emoji_post(10)
            config["screening"].update({"messages": True, "custom_emoji_threshold": 11})
            save()
            assert not await emoji_post(10)
            config["screening"]["custom_emoji_threshold"] = 0
            save()
            assert not await emoji_post(20)
            config["screening"]["custom_emoji_threshold"] = 10
            config["alerts"] = {"chat_id": -100777}
            save()
            before = len(calls)
            assert await emoji_post(10)
            delivered = [params for method, params in calls[before:] if method == "sendMessage"]
            assert len(delivered) == 1
            assert "Custom-emoji saturation: 10" in delivered[0]["text"]
            assert "😀" * 10 in delivered[0]["text"] and "https://t.me/c/" in delivered[0]["text"]
            config = original_config
            save()
            content_rules = deepcopy(config["keywords"]["bio_and_message_keywords"])
            config["keywords"]["bio_and_message_keywords"] = {}
            save()
            before = len(calls)
            assert not await feed(uid=41)
            assert not any(method == "getChat" for method, _ in calls[before:]), "No bio rules: do not fetch profiles"
            assert "name" in (await feed(uid=41, name="Impersonator"))[0]["matches"]
            config["use_global_keywords"] = False
            save()
            before = len(calls)
            assert not await feed(uid=42, name="Impersonator")
            assert len(calls) == before, "No applicable rules: do not fetch profiles or admins"
            config["use_global_keywords"] = True
            config["keywords"]["bio_and_message_keywords"] = content_rules
            save()
            assert not await feed(uid=11, text="dm me")
            assert not await feed(uid=12, text="dm me")
            assert not await feed(uid=88, text="dm me", **{"from": user(88, bot=True)})
            state["admins"].append(21)
            await membership(21, "member", "administrator")
            assert not await feed(text="dm me")
            state["admins"].remove(21)
            await membership(21, "administrator", "member")
            reports = await feed(text="marketing manager")
            assert "message" in reports[0]["matches"] and "bio" in reports[0]["matches"]
            assert reports[0]["message_types"] == ["text"]
            assert reports[0]["message_link"].startswith("https://t.me/c/1234567890/")
            report = (await feed(text="dm me", chat_username="public_group"))[0]
            assert report["message_link"].startswith("https://t.me/public_group/")
            report = (await feed(text="dm me", chat_type="group"))[0]
            assert report["message_link"] is None
            reply = {"message_id": 10, "date": NOW, "chat": {
                "id": CHAT, "type": "supergroup", "title": "Flex"}, "from": user(21), "text": "hello"}
            report = (await feed(text="dm me", reply_to_message=reply))[0]
            assert "None" not in report["message_link"]
            report = (await feed(text="dm me", is_topic_message=True, message_thread_id=55))[0]
            assert report["message_link"].endswith("?thread=55")
            media_file = {"file_id": "fake", "file_unique_id": "fake", "duration": 2}
            for field, label, payload in [
                ("photo", "photo", [{"file_id": "fake", "file_unique_id": "fake", "width": 100, "height": 100}]),
                ("audio", "audio", media_file), ("voice", "voice", media_file),
                ("video_note", "videonote", {**media_file, "length": 50}),
                ("document", "document", {"file_id": "fake", "file_unique_id": "fake", "file_name": "claim.html"}),
                ("animation", "gif", {**media_file, "width": 100, "height": 100}),
                ("video", "video", {**media_file, "width": 100, "height": 100}),
                ("sticker", "stickeranimated", {"file_id": "fake", "file_unique_id": "fake", "type": "regular",
                                                 "width": 100, "height": 100, "is_animated": True, "is_video": False}),
            ]:
                media = {field: payload}
                if field not in ("sticker", "video_note"):
                    media["caption"] = "dm me"
                report = (await feed(text=None, **media))[0]
                assert label in report["message_types"], (field, report["message_types"])
            report = (await feed(text=None, caption="dm me", media_group_id="album-1", photo=[{
                "file_id": "fake", "file_unique_id": "fake", "width": 100, "height": 100}]))[0]
            assert {"album", "photo", "text"} <= set(report["message_types"])
            report = (await feed(text="dm me", forward_origin={
                "type": "user", "date": NOW, "sender_user": user(44, bot=True)}))[0]
            assert {"forward", "forwardbot"} <= set(report["message_types"])
            report = (await feed(text="dm me", forward_origin={
                "type": "channel", "date": NOW, "chat": {"id": -100666, "type": "channel", "title": "Source"},
                "message_id": 1}))[0]
            assert "forwardchannel" in report["message_types"]
            report = (await feed(text="dm me", external_reply={
                "origin": {"type": "hidden_user", "date": NOW, "sender_user_name": "Private source"}}))[0]
            assert "externalreply" in report["message_types"]
            report = (await feed(text="/claim 🙂 dm me", via_bot=user(44, bot=True), entities=[
                {"type": "bot_command", "offset": 0, "length": 6},
                {"type": "custom_emoji", "offset": 7, "length": 2, "custom_emoji_id": "123"},
                {"type": "spoiler", "offset": 10, "length": 5}]))[0]
            assert {"command", "inline", "emojicustom", "spoiler"} <= set(report["message_types"])
            report = (await feed(text=None, rich_message={"blocks": [
                {"type": "collage", "blocks": [{"type": "slideshow", "blocks": []}]}]}))[0]
            assert {"richmessage", "collage", "slideshow"} <= set(report["message_types"])
            # Metadata alone must not introduce a new type-based detection rule.
            config["screening"]["bios"] = False
            save()
            assert not await feed(text=None, rich_message={"blocks": [{"type": "paragraph", "text": "hello"}]})
            config["screening"]["bios"] = True
            save()
            before = sum(method == "getChat" for method, _ in calls)
            assert await feed(text="hello", event="edited_message")  # Cached bio is still evaluated.
            assert sum(method == "getChat" for method, _ in calls) == before
            config["screening"]["bios"] = False
            save()
            assert not await feed(text="https://flex.example/official")
            assert await feed(text="https://flex.example.attacker.test")
            assert await feed(text="official", entities=[{
                "type": "text_link", "offset": 0, "length": 8, "url": "https://attacker.test"}])
            assert await feed(text=None, caption="dm me")
            assert await feed(text="hello", name="Impersonator")
            assert not await feed(text="dm me", sender_chat={"id": CHAT, "type": "supergroup", "title": "Flex"})
            assert await feed(text="dm me", sender_chat={"id": -555, "type": "channel", "title": "Channel"},
                              **{"from": user(88, bot=True)})
            config["screening"]["edits"] = False
            save()
            assert not await feed(text="dm me", event="edited_message")
            config["enabled"] = False
            save()
            assert not await feed(text="dm me")
            config["enabled"] = True
            config["screening"]["bios"] = True
            config["screening"]["bio_cache_seconds"] = 0
            save()
            state["profile_error"] = True
            report = (await feed(uid=22, text="dm me"))[0]
            assert report["bio_status"] == "unavailable" and "message" in report["matches"]
            state["admin_error"] = True
            await membership(22, "member", "member")
            assert (await feed(uid=22, text="dm me"))[0]["admin_status"] == "unknown"
            state["admin_error"] = False
            await membership(22, "member", "member")
            state["profile_error"] = False
            state["bio"] = None
            assert not await feed(uid=23)
            state["bio"] = "dm me"
            before = len(recorder.reports)
            await membership(24, "left", "member")
            assert len(recorder.reports) == before + 1
            assert recorder.reports[-1]["event"] == "join"
            assert recorder.reports[-1]["message_link"] is None and recorder.reports[-1]["message_types"] == []
            assert not await feed(text=None, new_chat_members=[user(24)], date=NOW + sequence)
            assert len(await feed(text=None, new_chat_members=[user(31), user(32)])) == 2
            sequence += 1
            before = sum(method == "getChat" for method, _ in calls)
            await app.process_update(Update.de_json({"update_id": sequence, "chat_join_request": {
                "chat": {"id": CHAT, "type": "supergroup", "title": "Flex"}, "from": user(33),
                "date": NOW + sequence, "user_chat_id": 33, "bio": "dm me for support",
            }}, app.bot))
            assert not errors
            assert recorder.reports[-1]["event"] == "join_request"
            assert sum(method == "getChat" for method, _ in calls) == before
            config["alerts"] = {"chat_id": -100777, "message_thread_id": 44}
            save()
            report = (await feed(uid=25, text="dm me " + "x" * 10000))[0]
            assert report["mode"] == "observe"
            sent = [params for method, params in calls if method == "sendMessage"]
            assert len(sent[-1]["text"]) < 4096
            assert "parse_mode" not in sent[-1] and str(sent[-1]["message_thread_id"]) == "44"
            assert "https://t.me/c/1234567890/" in sent[-1]["text"] and "Types: text" in sent[-1]["text"]
            original_keywords = deepcopy(config["keywords"])
            config["keywords"]["username_keywords"] = {"substring": ["x" * n for n in range(1, 21)]}
            config["keywords"]["bio_and_message_keywords"]["regex_patterns"] = [
                r"dm me(?#" + "x" * 190 + str(n) + ")" for n in range(20)]
            save()
            state["bio"] = "dm me unique-bio-evidence"
            await feed(uid=35, name="x" * 100, text="dm me " + "🚩" * 5000)
            long_alert = [params for method, params in calls if method == "sendMessage"][-1]["text"]
            assert len(long_alert.encode("utf-16-le")) // 2 <= 4096
            assert all(field in long_alert.lower() for field in ["name", "message", "bio"])
            assert "dm me" in long_alert and "🚩" in long_alert, "Every matched field needs alert evidence"
            assert "unique-bio-evidence" in long_alert
            state["bio"] = "dm me"
            config["keywords"] = original_keywords
            save()
            state["alert_error"] = True
            assert await feed(uid=26, text="dm me")
            assert await feed(uid=27, text="dm me")
            # Bad edits must not remove working screening rules.
            config["screening"]["messagez"] = True
            save()
            assert await feed(uid=28, text="dm me")
            config["screening"].pop("messagez")
            config["keywords"]["bio_and_message_keywords"]["regex_patterns"] = ["["]
            save()
            assert await feed(uid=29, text="dm me")
            config["keywords"]["bio_and_message_keywords"]["regex_patterns"] = []
            save()
            original_yaml = path.read_text()
            path.write_text("screening: [\n")
            assert await feed(uid=29, text="dm me")
            path.write_text(original_yaml)
            original_global = global_path.read_text()
            global_path.write_text("global_keywords: [\n")
            assert "name" in (await feed(uid=29, name="Impersonator"))[0]["matches"]
            global_path.unlink()
            assert "name" in (await feed(uid=29, name="Impersonator"))[0]["matches"]
            global_path.write_text(original_global)
            duplicate = groups / "duplicate.yaml"
            duplicate.write_text(original_yaml)
            assert not await feed(uid=29, text="dm me")
            duplicate.unlink()
            config["alerts"] = {"chat_id": None}
            config["screening"].update({"messages": False, "edits": False, "names": False,
                                         "bios": False, "joins": False})
            save()
            assert not await feed(uid=29, text="dm me")
            before = len(recorder.reports)
            await membership(34, "left", "member")
            assert len(recorder.reports) == before
            config["screening"]["messages"] = True
            save()
            assert await feed(uid=29, text="dm me")
            config["screening"].update({"messages": False, "edits": True})
            save()
            assert not await feed(uid=29, text="dm me")
            assert await feed(uid=29, text="dm me", event="edited_message")
            # Audit actual routed events in persistent JSONL, including passes and skips.
            from telegram_recording import JsonlRecorder
            record_path = root / "records" / "events.jsonl"

            def records():
                return [json.loads(line) for line in record_path.read_text().splitlines()]

            assert any(row.get("skip_reason") == "duplicate_join" for row in records())
            config = deepcopy(recording_config)
            config["screening"]["bio_cache_seconds"] = 0
            save()
            state["bio"] = None
            await feed(uid=61, text="ordinary question\n🧑🏽‍🎤")
            row = records()[-1]
            assert row["verdict"] == "no_match" and row["verdict_source"] == "rules"
            assert row["message"] == "ordinary question\n🧑🏽‍🎤" and row["bio_status"] == "empty_or_hidden"
            assert row["bio"] is None and row["processing_ms"] >= 0
            assert row["update_id"] and row["observed_at"] and row["recorded_at"]
            state["bio"] = "https://profile.example/bio"
            await feed(uid=62, text="legitimate question", **{"from": {
                "id": 62, "first_name": "Alice", "last_name": "Example", "username": "alice_example", "is_bot": False}})
            row = records()[-1]
            assert row["verdict"] == "flagged" and "bio" in row["matches"]
            assert row["message"] == "legitimate question" and row["username"] == "alice_example"
            assert row["name"] == "Alice Example" and row["last_name"] == "Example"
            assert row["bio"] == state["bio"] and row["urls"]["bio"] == [state["bio"]]
            assert row["message_link"].startswith("https://t.me/c/")
            state["bio"] = None
            target = "https://outside.example/path"
            await feed(uid=63, text="😀 " + target, entities=[{
                "type": "url", "offset": 3, "length": len(target)}])
            assert records()[-1]["urls"]["message"] == [target]
            await feed(uid=63, text=None, caption="😀 Link", caption_entities=[{
                "type": "text_link", "offset": 3, "length": 4, "url": target}])
            row = records()[-1]
            assert row["caption"] == "😀 Link" and row["urls"]["caption"] == [target]
            assert row["caption_entities"][0]["url"] == target
            await feed(uid=63, text="original", message_id=444222)
            await feed(uid=63, text="dm me", event="edited_message", message_id=444222, edit_date=NOW + 999)
            versions = [r for r in records() if r["message_id"] == 444222]
            assert [r["event"] for r in versions] == ["message", "edit"]
            assert [r["verdict"] for r in versions] == ["no_match", "flagged"]
            assert versions[-1]["edit_date"] and versions[0]["update_id"] != versions[-1]["update_id"]
            rich = {"blocks": [{"type": "paragraph", "text": "raw rich text"}]}
            await feed(uid=63, text=None, rich_message=rich)
            assert records()[-1]["rich_message"] == rich
            before_calls = len(calls)
            for uid, reason in ((11, "admin"), (12, "trusted_user"), (88, "bot")):
                options = {"from": user(88, bot=True)} if uid == 88 else {}
                await feed(uid=uid, text="dm me", **options)
                assert records()[-1]["skip_reason"] == reason and records()[-1]["verdict"] == "skipped"
            await feed(text="dm me", sender_chat={"id": CHAT, "type": "supergroup", "title": "Flex"})
            assert records()[-1]["skip_reason"] == "anonymous_admin"
            assert len(calls) == before_calls, "Recording exemptions must not add RPCs"
            config["screening"]["edits"] = False
            save()
            await feed(text="dm me", event="edited_message")
            assert records()[-1]["skip_reason"] == "edits_disabled"
            before_rows = len(records())
            await feed(chat=-100999)
            await feed(uid=43, chat=43, chat_type="private", text="private-not-recorded")
            config["enabled"] = False
            save()
            await feed(text="dm me")
            assert len(records()) == before_rows
            config["enabled"] = True
            save()
            await feed(text="123:TEST")
            assert "123:TEST" not in record_path.read_text(), "Recording must redact bot tokens"
            state["profile_error"] = True
            await feed(uid=64, text="dm me")
            assert records()[-1]["bio_status"] == "unavailable" and records()[-1]["bio"] is None
            state["profile_error"] = False
            config["alerts"] = {"chat_id": -100777}
            save()
            state["alert_error"] = True
            await feed(text="dm me")
            assert records()[-1]["alert_delivery"] == "failed" and records()[-1]["verdict"] == "flagged"
            state["alert_error"] = False
            await feed(text="dm me")
            assert records()[-1]["alert_delivery"] == "sent"
            config["alerts"] = {"chat_id": None}
            save()
            engine = app.bot_data["screening"]
            original_screen = engine._screen

            async def broken_screen(*args, **kwargs):
                raise RuntimeError("123:TEST must not leak")

            engine._screen = broken_screen
            try:
                try:
                    await feed(text="keep evidence on error")
                except RuntimeError:
                    pass
                else:
                    raise AssertionError("Injected screening failure did not propagate")
            finally:
                engine._screen = original_screen
            assert records()[-1]["verdict"] == "error" and records()[-1]["error"] == "RuntimeError"
            assert records()[-1]["message"] == "keep evidence on error"
            before_rows = len(records())
            config["record_events"] = False
            save()
            await feed(text="ordinary")
            assert len(records()) == before_rows
            config["record_events"] = True
            save()
            # Serialization/metadata failures must also leave screening operational.
            import telegram_worker as worker
            original_builder = worker.event_record

            def broken_record(*args, **kwargs):
                raise ValueError("123:TEST must not leak")

            worker.event_record = broken_record
            try:
                assert await feed(text="dm me")
            finally:
                worker.event_record = original_builder
            original_recorder = engine.recorder
            blocked = root / "blocked-records"
            blocked.write_text("not a directory")
            engine.recorder = JsonlRecorder(blocked, token="123:TEST")
            try:
                assert await feed(text="dm me"), "Storage failures must not interrupt detections"
            finally:
                engine.recorder.close()
                engine.recorder = original_recorder
            # Exercise rotation and reopening through real routed updates.
            rotating = root / "rotating-records"
            engine.recorder = JsonlRecorder(rotating, token="123:TEST", max_bytes=2500, backup_count=2)
            for index in range(8):
                await feed(text="ordinary " + str(index) + "x" * 500)
            engine.recorder.close()
            files = list(rotating.glob("events.jsonl*"))
            assert len(files) == 3
            assert all(p.stat().st_mode & 0o077 == 0 for p in files)
            assert all(json.loads(line) for p in files for line in p.read_text().splitlines())
            engine.recorder = JsonlRecorder(rotating, token="123:TEST", max_bytes=2500, backup_count=2)
            await feed(text="after reopening")
            engine.recorder.close()
            assert json.loads((rotating / "events.jsonl").read_text().splitlines()[-1])["message"] == "after reopening"
            engine.recorder = original_recorder
            recording_evidence = {"records": len(records()), "rotation_files": len(files),
                                  "verdicts": sorted({row["verdict"] for row in records()}),
                                  "versions_preserved": len(versions), "storage_failure_continues": True}

            # Exercise distinct bio rules, delivery cooldown and native rich content.
            from unittest.mock import patch

            config = deepcopy(recording_config)
            config["screening"].update(bio_cache_seconds=0, bio_alert_cooldown_seconds=3600,
                                       custom_emoji_threshold=10)
            config["alerts"] = {"chat_id": -100777}
            config["keywords"]["bio_and_message_keywords"]["regex_patterns"].append(r"[\u200B-\u200D]")
            config["keywords"]["bio_keywords"] = {
                "simple_keywords": ["dm me"], "regex_patterns": [r"t\.me/(?:\+|addlist/)"]}
            save()
            state["bio"] = "Professional profile https://linkedin.example/person ❤️‍🩹"
            assert not await feed(uid=71, text="Oohhh🧑🏽‍🎤")
            assert records()[-1]["message"] == "Oohhh🧑🏽‍🎤"
            assert await feed(uid=71, text="s\u200dtrange 🧑🏽‍🎤")
            assert await feed(uid=71, text="https://outside.example")
            state["bio"] = "https://t.me/+invite"
            before = sum(method == "sendMessage" for method, _ in calls)
            assert await feed(uid=72)
            await feed(uid=72)
            row = records()[-1]
            assert row["verdict"] == "flagged" and row["alert_delivery"] == "suppressed_duplicate_bio"
            assert sum(method == "sendMessage" for method, _ in calls) == before + 1
            with patch("telegram_worker.monotonic", return_value=worker.monotonic() + 3601):
                await feed(uid=72)
                assert records()[-1]["alert_delivery"] == "sent"
            state["bio"] = "Ordinary profile"
            assert not await feed(uid=72)
            state["bio"] = "https://t.me/+invite"
            await feed(uid=72)
            assert records()[-1]["alert_delivery"] == "sent"
            await feed(uid=72, text="dm me")
            assert records()[-1]["alert_delivery"] == "sent"
            state["bio"] = "https://t.me/addlist/another"
            await feed(uid=72)
            assert records()[-1]["alert_delivery"] == "sent"
            config["alerts"] = {"chat_id": -100888}
            save()
            await feed(uid=72)
            assert records()[-1]["alert_delivery"] == "sent"
            config["screening"]["bio_alert_cooldown_seconds"] = 0
            save()
            await feed(uid=72)
            assert records()[-1]["alert_delivery"] == "sent"
            config["screening"]["bio_alert_cooldown_seconds"] = 3600
            save()
            state["alert_error"] = True
            await feed(uid=73)
            assert records()[-1]["alert_delivery"] == "failed"
            state["alert_error"] = False
            await feed(uid=73)
            assert records()[-1]["alert_delivery"] == "sent"
            state["bio"] = None
            rich = {"blocks": [{"type": "details", "summary": "Summary", "blocks": [
                {"type": "list", "items": [{"blocks": [
                    {"type": "paragraph", "text": ["d", {"type": "bold", "text": "m"}, " me"]}]}]},
                {"type": "table", "cells": [[{"text": {"type": "url", "text": "read more",
                                                       "url": "https://outside.example/nested"}}]]},
                {"type": "photo", "photo": [{"file_id": "secret media identifier"}],
                 "caption": {"text": "Image caption"}},
                {"type": "buttons", "buttons": [{"text": "Sign in",
                                                  "login_url": {"url": "https://outside.example/login"}}]},
            ]}]}
            report = (await feed(uid=74, text=None, rich_message=rich))[0]
            assert "dm me" in report["matches"]["message"]
            assert "secret media identifier" not in report["evidence"]["message"]
            row = records()[-1]
            assert {"https://outside.example/nested", "https://outside.example/login"} == set(row["urls"]["rich_message"])
            assert "Image caption" in row["rich_text"] and row["rich_message"] == rich
            rich_link = {"blocks": [{"type": "paragraph", "text": {
                "type": "url", "text": "hello", "url": "https://outside.example"}}]}
            assert await feed(uid=74, text=None, event="edited_message", rich_message=rich_link)
            rich_link["blocks"][0]["text"]["url"] = "https://flex.example/official"
            assert not await feed(uid=74, text=None, rich_message=rich_link)
            rich_emoji = {"type": "custom_emoji", "custom_emoji_id": "42", "alternative_text": "😀"}
            for count in (9, 10):
                media = {"blocks": [{"type": "paragraph", "text": [rich_emoji] * count}]}
                assert bool(await feed(uid=74, text=None, rich_message=media)) == (count == 10)
                assert records()[-1]["custom_emoji_count"] == count
            assert not await feed(uid=11, text=None, rich_message=rich)
            assert not await feed(uid=74, text=None, rich_message={"blocks": [None, 42, {"type": "paragraph"}]})
            oversized = {"type": "paragraph", "text": "dm me"}
            for _ in range(55):
                oversized = {"type": "details", "blocks": [oversized]}
            bounded = {"blocks": [oversized, {"type": "paragraph", "text": "dm me"}]}
            assert await feed(uid=74, text=None, rich_message=bounded)
            assert records()[-1]["rich_text"] == "dm me"
            config["keywords"]["bio_and_message_keywords"]["regex_patterns"].append(
                r"(?i)\btg:(?://)?(?:join\?invite=|addlist\?slug=)[a-z0-9_-]+")
            config["keywords"]["bio_keywords"] = {
                "simple_keywords": ["dm me"], "regex_patterns": ["support"],
                "url_regex_patterns": [r"^(?:https?://)?t\.me/(?:\+|addlist/)",
                                       r"(?i)\btg:(?://)?(?:join\?invite=|addlist\?slug=)[a-z0-9_-]+"]}
            save()
            state["bio"] = "https://support.example/profile"
            assert not await feed(uid=75)
            assert records()[-1]["bio"] == state["bio"]
            state["bio"] = "DM me for support https://support.example/profile"
            assert "bio" in (await feed(uid=75))[0]["matches"]
            state["bio"] = "https://example.org/?next=t.me/+fake"
            assert not await feed(uid=75)
            state["bio"] = "tg:join?invite=InviteHash"
            assert "bio" in (await feed(uid=75))[0]["matches"]
            state["bio"] = None
            intro = {"type": "paragraph", "text": "Here is some background. " * 60}
            for target in ("tg://join?invite=InviteHash", "tg:addlist?slug=FolderSlug",
                           "https://outside.example/claim"):
                link = {"type": "paragraph", "text": {"type": "url", "text": "Read more", "url": target}}
                assert await feed(uid=76, text=None, rich_message={"blocks": [intro, link]})
                assert target in [params for method, params in calls if method == "sendMessage"][-1]["text"]
                assert target in records()[-1]["urls"]["rich_message"]
            late_phrase = {"type": "paragraph", "text": "Please dm me about the offer"}
            assert await feed(uid=76, text=None, rich_message={"blocks": [intro, late_phrase]})
            assert "Please dm me about the offer" in [
                params for method, params in calls if method == "sendMessage"][-1]["text"]
            button_target = "https://outside.example/button"
            for kind in ("url", "login_url", "web_app"):
                link = button_target if kind == "url" else {"url": button_target}
                keyboard = {"inline_keyboard": [[{"text": "Details", kind: link}]]}
                assert "message" in (await feed(uid=76, text="Details", reply_markup=keyboard))[0]["matches"]
                assert records()[-1]["urls"]["buttons"] == [button_target]
            keyboard = {"inline_keyboard": [[{"text": "Details", "url": "https://flex.example/official"}]]}
            assert not await feed(uid=76, text="Details", reply_markup=keyboard)
            assert "message" in (await feed(
                uid=76, text="dm me", sender_chat={"id": -1007654321, "type": "channel"},
            ))[0]["matches"]
            media = [{"file_id": "photo", "file_unique_id": "unique", "width": 10, "height": 10}]
            assert not await feed(uid=76, text=None, photo=media)
            row = records()[-1]
            assert row["screened_fields"] == ["name"] and row["verdict"] == "no_match"
            config["screening"].update(names=False, bios=False)
            save()
            assert not await feed(uid=76, text=None, photo=media)
            row = records()[-1]
            assert row["verdict"] == "skipped" and row["skip_reason"] == "no_screenable_content"
            assert row["screened_fields"] == [] and "photo" in row["message_types"]
            assert "message" in (await feed(uid=76, text=None, caption="dm me", photo=media))[0]["matches"]
            assert records()[-1]["screened_fields"] == ["message"]
            old_global = global_path.read_text()
            updated_global = global_path.with_suffix(".new")
            updated_global.write_text("global_keywords:\n  bio_and_message_keywords:\n    simple_keywords: ['updated global rule']\n")
            updated_global.replace(global_path)
            assert "updated global rule" in (await feed(uid=76, text="updated global rule"))[0]["matches"]["message"]
            global_path.write_text(old_global)
            recording_evidence["rich_and_bio_screening"] = "passed"

            # Exercise actual CLI/poller startup on an authentication failure. PTB's
            # exception contains the fake token; the emitted traceback must redact it.
            state["invalid_token"] = True
            child_code = """
import sys
from pathlib import Path
import telegram_worker as worker
original = worker.build_application
groups, global_path, base_url = Path(sys.argv[1]), Path(sys.argv[2]), sys.argv[3]
worker.build_application = lambda token: original(token, config_dir=groups,
    global_config=global_path, base_url=base_url)
sys.argv = ["telegram_worker.py", *sys.argv[4:]]
worker.main()
"""
            env = {**os.environ, "TELEGRAM_BOT_TOKEN": "123:TEST"}
            child = await asyncio.to_thread(subprocess.run, [sys.executable, "-B", "-c", child_code,
                                            str(groups), str(global_path),
                                            f"http://127.0.0.1:{server.server_port}/bot"],
                                            env=env, capture_output=True, text=True, timeout=15)
            assert child.returncode != 0
            assert "123:TEST" not in child.stdout + child.stderr
            assert "InvalidToken" in child.stderr and "[REDACTED]" in child.stderr
            state["invalid_token"] = False
            state["group_access_error"] = True
            child = await asyncio.to_thread(subprocess.run, [sys.executable, "-B", "-c", child_code,
                                            str(groups), str(global_path),
                                            f"http://127.0.0.1:{server.server_port}/bot", "--check"],
                                            env=env, capture_output=True, text=True, timeout=15)
            assert child.returncode != 0, "A failed --check must exit unsuccessfully"
            assert "123:TEST" not in child.stdout + child.stderr
            allowed = {"getMe", "getChat", "getChatAdministrators", "sendMessage"}
            assert {method for method, _ in calls} <= allowed
            return {"status": "passed", "recording": recording_evidence, "observations": len(recorder.reports), "api_calls": len(calls),
                    "methods": sorted({method for method, _ in calls}),
                    "checks": ["real PTB routing", "group/config/field switches", "admin/trusted/bot exemptions",
                               "text/edit/caption/name/hidden URL", "trusted URLs and lookalikes",
                               "available/missing/unavailable/cached bio", "joins/join requests/duplicate join updates",
                               "admin promotion/demotion and lookup failure", "anonymous/channel senders",
                               "bounded optional alerts retain all field evidence", "alert delivery failure",
                               "invalid edits retain last valid rules", "duplicate IDs and explicit disable",
                               "no API reads without rules", "access-check failure exit status",
                               "private onboarding records chat ID without commands or replies",
                               "public/private/topic/basic-group/join links and media/context labels",
                               "rich-message metadata without type-based detection changes",
                               "custom-emoji saturation boundaries/captions/edits/exemptions/disable/private delivery",
                               "JSONL passes/flags/skips/errors, full evidence, edit versions and URLs",
                               "private/disabled-group exclusion, storage/serialization failures, rotation and reopen",
                               "late match excerpts, Telegram deep links, and separate bio URL matching",
                               "inline button URLs, media coverage labels, and atomic shared rule reload",
                               "startup authentication failure redacts credentials", "no enforcement"]}
        finally:
            await app.shutdown()
            app.bot_data["screening"].recorder.close()
            log.removeHandler(recorder)
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--artifact", type=Path, required=True)
    args = parser.parse_args()
    outcome = asyncio.run(verify())
    root = Path(__file__).resolve().parents[2]
    outcome["sources"] = {name: hashlib.sha256((root / name).read_bytes()).hexdigest()
                          for name in ["telegram_worker.py", "telegram_config.py", "telegram_recording.py", "telegram_content.py", "utils/text_filters.py",
                                       "tests/e2e/verify_telegram.py"]}
    args.artifact.parent.mkdir(parents=True, exist_ok=True)
    args.artifact.write_text(json.dumps(outcome, indent=2) + "\n")
    print(json.dumps(outcome, indent=2))
