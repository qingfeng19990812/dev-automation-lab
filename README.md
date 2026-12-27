# 代理节点订阅（总订阅 + 优选订阅）

每天汇总约 10000 个公开候选节点并去重，每 2 小时用 mihomo 做真实代理连接复测，
保留长期可用节点、剔除失效节点，节点名标注中文地区、延迟、网速、纯净度和稳定天数，
例如：`香港-01｜延迟86ms｜速度42.5Mbps｜纯净度82｜稳定6天`。

## 订阅链接

本仓库为公开仓库，客户端可直接使用下面的 Raw 链接。

| 订阅 | Clash / FlClash / Mihomo | v2rayNG / v2rayN / Shadowrocket |
|---|---|---|
| 总订阅（近期可用，最高 3000 个） | `https://raw.githubusercontent.com/qingfeng19990812/proxy-subscription/main/subscriptions/all.yaml` | `https://raw.githubusercontent.com/qingfeng19990812/proxy-subscription/main/subscriptions/all.txt` |
| 优选订阅（综合评分前 150） | `https://raw.githubusercontent.com/qingfeng19990812/proxy-subscription/main/subscriptions/best.yaml` | `https://raw.githubusercontent.com/qingfeng19990812/proxy-subscription/main/subscriptions/best.txt` |

`all-raw.txt` / `best-raw.txt` 是未编码的分享链接列表，供调试用。
`subscriptions/report.json` 和 `STATUS.md` 记录每轮的原始候选数、去重数、实测数和可用数。

## 工作方式

- GitHub Actions 每 2 小时运行一次（`.github/workflows/update.yml`），每次都会重新拉取
  `sources.json` 里的全部公开来源，因此候选池刷新频率高于“每天一次”的要求。
- 去重按节点配置本身计算（忽略名称），历史保存在 `data/state.json`：
  首次出现、最近出现、成功/失败次数、连续失败、延迟、网速、地区、纯净度。
- **每轮检测全部已知节点，不设上限**（分批运行多个 mihomo 实例）；覆盖率不是 100% 时
  本轮直接失败、不发布，保留上一版订阅。延迟是经节点访问 `generate_204` 的真实代理延迟，
  不是裸 TCP 连接。`subscriptions/report.json` 记录每轮的实测数、未测数和覆盖率。
- 只对延迟最靠前的 80 个做 1MB 小流量下载测速，避免对免费节点造成异常流量。
- 只有**本轮实测通过**的节点才会进入总订阅和优选订阅；本轮失败的立即移出，
  历史仍保留，之后测通会重新进入。7 天未再出现的节点从历史中清除。
- 地区与纯净度对**每个可用节点**都做查询（按 IP 缓存，只查新地址），来自 GeoIP 和
  IP 类型数据（住宅/机房/移动、代理标记），是估算值；查不到时标“未知”，不编造分数。

## 重要说明

- 检测点是 GitHub Actions 所在位置（海外）。它能证明节点本身可用，
  **不能证明从中国大陆电信/联通/移动可达**，延迟和网速也不代表大陆实际表现。
  导入后请在本地客户端再测一次，以本地结果为准。
- 免费公共节点由陌生人运营，可能记录流量。不要用于网银、支付、主邮箱或公司账号。
- 节点随时可能失效；请在客户端开启订阅自动更新（建议 2–6 小时）。

## 本地试运行

```bash
pip install -r requirements.txt
python scripts/update.py --no-test        # 只拉取合并，不测速
MIHOMO_BIN=/path/to/mihomo python scripts/update.py
python -m unittest discover -s tests
```
