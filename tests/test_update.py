import base64
import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import update  # noqa: E402


def b64(text):
    return base64.b64encode(text.encode()).decode()


class ParseTests(unittest.TestCase):
    def test_ss_sip002(self):
        user = base64.urlsafe_b64encode(b"aes-256-gcm:secret").decode().rstrip("=")
        node = update.parse_link(f"ss://{user}@hk.example.com:8388#香港节点")
        self.assertEqual(node["clash"]["type"], "ss")
        self.assertEqual(node["clash"]["cipher"], "aes-256-gcm")
        self.assertEqual(node["clash"]["server"], "hk.example.com")

    def test_vless_reality(self):
        link = ("vless://11111111-1111-1111-1111-111111111111@jp.example.com:443"
                "?security=reality&sni=www.example.com&fp=chrome&pbk=KEY&sid=ab"
                "&type=tcp&flow=xtls-rprx-vision#日本")
        clash = update.parse_link(link)["clash"]
        self.assertEqual(clash["type"], "vless")
        self.assertEqual(clash["reality-opts"]["public-key"], "KEY")
        self.assertEqual(clash["flow"], "xtls-rprx-vision")

    def test_vmess_ws(self):
        payload = {"v": "2", "ps": "新加坡", "add": "sg.example.com", "port": "443",
                   "id": "22222222-2222-2222-2222-222222222222", "aid": "0",
                   "net": "ws", "host": "cdn.example.com", "path": "/ws", "tls": "tls"}
        clash = update.parse_link("vmess://" + b64(json.dumps(payload)))["clash"]
        self.assertEqual(clash["network"], "ws")
        self.assertEqual(clash["ws-opts"]["headers"]["Host"], "cdn.example.com")
        self.assertTrue(clash["tls"])

    def test_trojan_and_hysteria2(self):
        trojan = update.parse_link(
            "trojan://pw@tw.example.com:443?sni=tw.example.com#台湾")["clash"]
        self.assertEqual(trojan["password"], "pw")
        hy2 = update.parse_link(
            "hysteria2://pw@us.example.com:443?sni=us.example.com&insecure=1#美国")["clash"]
        self.assertEqual(hy2["type"], "hysteria2")
        self.assertTrue(hy2["skip-cert-verify"])

    def test_base64_subscription_and_dedupe(self):
        user = base64.urlsafe_b64encode(b"aes-128-gcm:pw").decode().rstrip("=")
        link = f"ss://{user}@hk.example.com:8388#香港"
        nodes, raw = update.extract_nodes(b64(link + "\n" + link))
        self.assertEqual(raw, 2)
        ids = {update.node_id(n["clash"], n["link"]) for n in nodes}
        self.assertEqual(len(ids), 1)

    def test_clash_yaml_extract(self):
        text = ("proxies:\n  - name: 日本-01\n    type: ss\n"
                "    server: jp.example.com\n    port: 8388\n"
                "    cipher: aes-256-gcm\n    password: pw\n")
        nodes, raw = update.extract_nodes(text)
        self.assertEqual((raw, len(nodes)), (1, 1))
        self.assertEqual(update.guess_region(nodes[0]["original_name"]), "日本")
        regenerated = update.clash_to_link(nodes[0]["clash"], "日本-01")
        self.assertTrue(regenerated.startswith("ss://"))

    def test_region_and_purity(self):
        self.assertEqual(update.guess_region("🇭🇰 Hong Kong 01"), "香港")
        self.assertEqual(update.guess_region("mystery"), "未知地区")
        score, kind = update.purity_score({"hosting": True, "proxy": True})
        self.assertLess(score, 40)
        self.assertIn("机房", kind)

    def test_choose_test_ids_no_cap_means_all(self):
        moment = datetime(2026, 12, 27, tzinfo=timezone.utc)
        records = {f"id{i}": {"clash": {"port": 443}, "region": "香港"}
                   for i in range(50)}
        self.assertEqual(len(update.choose_test_ids(records, moment, 0)), 50)
        self.assertEqual(len(update.choose_test_ids(records, moment, 10)), 10)

    def test_only_this_run_passes_are_published(self):
        import tempfile
        moment = datetime(2026, 12, 27, tzinfo=timezone.utc)
        stamp = update.iso(moment)
        base = {"clash": {"name": "x", "type": "ss", "server": "hk.example.com",
                          "port": 8388, "cipher": "aes-256-gcm", "password": "pw"},
                "link": "", "region": "香港", "latency_ms": 80, "purity": 80,
                "speed_mbps": None, "success": 1, "fail": 0,
                "consecutive_fail": 0, "first_seen": stamp}
        passed = dict(base, last_tested=stamp, last_success=stamp)
        stale = dict(base, last_tested="2026-12-26T00:00:00+00:00",
                     last_success="2026-12-26T00:00:00+00:00")
        failed = dict(base, last_tested=stamp,
                      last_success="2026-12-26T00:00:00+00:00",
                      consecutive_fail=1)
        records = {"passed": passed, "stale": stale, "failed": failed}
        with tempfile.TemporaryDirectory() as tmp:
            all_ids, best_ids = update.write_outputs(
                records, moment, Path(tmp))
        self.assertEqual(all_ids, ["passed"])
        self.assertEqual(best_ids, ["passed"])

    def test_sanitize_and_yaml_quoting(self):
        bad = {"type": "ss", "server": "x.example.com", "port": 443,
               "cipher": "base64junk", "password": "pw"}
        self.assertIsNone(update.sanitize_clash(bad))
        alias = dict(bad, cipher="chacha20-poly1305")
        self.assertEqual(update.sanitize_clash(alias)["cipher"],
                         "chacha20-ietf-poly1305")
        vmess = {"type": "vmess", "server": "x.example.com", "port": 443,
                 "uuid": "u", "cipher": "tls"}
        self.assertEqual(update.sanitize_clash(vmess)["cipher"], "auto")
        self.assertIn("short-id: '08'",
                      update.dump_yaml({"short-id": "08"}))

    def test_asia_outranks_us_in_score(self):
        moment = datetime(2026, 12, 27, tzinfo=timezone.utc)
        base = {"latency_ms": 50, "speed_mbps": None, "purity": 90,
                "success": 1, "fail": 0, "consecutive_fail": 0,
                "first_seen": update.iso(moment)}
        us = dict(base, region="美国", latency_ms=10)
        hk = dict(base, region="香港", latency_ms=900)
        self.assertGreater(update.score(hk, moment), update.score(us, moment))

    def test_three_sort_orders_written(self):
        import tempfile
        moment = datetime(2026, 12, 27, tzinfo=timezone.utc)
        stamp = update.iso(moment)
        def rec(region, latency):
            return {"clash": {"name": "x", "type": "ss",
                              "server": f"{region}.example.com", "port": 8388,
                              "cipher": "aes-256-gcm", "password": "pw"},
                    "link": "", "region": region, "latency_ms": latency,
                    "purity": 80, "speed_mbps": None, "success": 1, "fail": 0,
                    "consecutive_fail": 0, "first_seen": stamp,
                    "last_tested": stamp, "last_success": stamp}
        records = {"us": rec("美国", 10), "hk": rec("香港", 900),
                   "jp": rec("日本", 100)}
        with tempfile.TemporaryDirectory() as tmp:
            update.write_outputs(records, moment, Path(tmp))
            latency = (Path(tmp) / "latency.yaml").read_text()
            region = (Path(tmp) / "region.yaml").read_text()
        self.assertLess(latency.index("美国"), latency.index("香港"))
        self.assertLess(region.index("香港"), region.index("日本"))
        self.assertLess(region.index("日本"), region.index("美国"))

    def test_display_name(self):
        moment = datetime(2026, 12, 27, tzinfo=timezone.utc)
        rec = {"region": "香港", "latency_ms": 86, "speed_mbps": 42.5,
               "purity": 82, "first_seen": "2026-12-21T00:00:00+00:00"}
        name = update.display_name(rec, 1, moment)
        self.assertEqual(name, "香港-01｜延迟86ms｜速度42.5Mbps｜纯净度82｜稳定6天")


if __name__ == "__main__":
    unittest.main()
