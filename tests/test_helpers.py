import unittest

import kol_alert_bot as bot
import verify_latency as vl


class TestKolAlertsAndVerifier(unittest.TestCase):
    def test_snowflake_decoding(self) -> None:
        # 0 >> 22 + epoch == TWITTER_EPOCH_MS
        self.assertEqual(vl.snowflake_ms("0"), 1_288_834_974_657)
        # Synthetic Snowflake with offset 1000 ms
        tid = str(1000 << 22)
        self.assertEqual(vl.snowflake_ms(tid), 1_288_834_975_657)

    def test_extract_contracts_text_and_ocr(self) -> None:
        evm = "0x1234567890abcdef1234567890abcdef12345678"
        sol = "So11111111111111111111111111111111111111112"
        found = bot.extract_contracts(
            f"Check {evm}",
            [sol],
            f"duplicate {evm}",
        )
        self.assertEqual(found, [evm, sol])

    def test_disconnect_classification_uses_code(self) -> None:
        self.assertEqual(bot.classify_disconnect({"code": "key_expired", "reason": "anything"}), ("fatal", None))
        # key_blocked shares the same human reason string as invalid keys, so d.code MUST win.
        action, wait = bot.classify_disconnect(
            {"code": "key_blocked", "reason": "Invalid or expired API key", "retry_after": 3600}
        )
        self.assertEqual(action, "retry_after")
        self.assertEqual(wait, 3600.0)
        self.assertEqual(bot.classify_disconnect({"code": "transient_restart"}), ("reconnect", None))

    def test_cursor_guard(self) -> None:
        self.assertTrue(bot.should_advance_cursor("twitter.post.new", "evt_1900000000000000001"))
        self.assertFalse(bot.should_advance_cursor("twitter.post.new", "1900000000000000001"))
        self.assertFalse(bot.should_advance_cursor("twitter.post.update", "evt_1900000000000000001"))
        self.assertFalse(bot.should_advance_cursor("twitter.tweet.deleted", "evt_del_test_1"))
        self.assertFalse(bot.should_advance_cursor("twitter.space.live", "evt_sp_1"))

    def test_deleted_tweet_null_id_bypasses_dedupe(self) -> None:
        self.assertIsNone(bot.delete_dedupe_key("evt_del_abc_1", {"tweet_id": None}))
        self.assertIsNone(bot.delete_dedupe_key("evt_del_abc_1", {}))
        self.assertEqual(bot.delete_dedupe_key("evt_del_abc_1", {"tweet_id": "12345"}), "evt_del_abc_1:12345")

    def test_percentile(self) -> None:
        vals = [100.0, 200.0, 300.0, 400.0, 500.0]
        self.assertEqual(vl.percentile(vals, 50), 300.0)
        self.assertEqual(vl.percentile(vals, 25), 200.0)


if __name__ == "__main__":
    unittest.main()
