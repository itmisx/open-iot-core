"""验证设备上下线事件跨节点（OBS-010、OBS-166）。

$aws/events/presence/{connected|disconnected}/{clientId} 由**设备接入的那个
节点**产出，而订阅它的后端应用连在哪个节点上是没法约定的。所以这条验收的
形状是：订阅在节点 b，设备连节点 a。

拿同节点证明不了这件事（§6.19）。而且它恰好踩在本仓库那个踩过一次的坑上
（§6.20）：presence 主题是扁平的保留主题（topic.Classify 归为
ClassReservedExact），**精确订阅跨节点根本不投**——只有通配符订阅进兴趣表。
所以这里订阅 `$aws/events/presence/+/+`，而 `.../connected/<设备名>` 这种
精确订阅只能收到本节点的设备，那是 ARCH-017 的代价，写在 PRD 的边界里。

订阅侧用控制台的 MQTT 测试客户端（管理面 WebSocket），理由同 crossnode.py：
它的订阅走 Router.Subscribe，而投递经 deliverTap，与设备同一条路由；设备侧
必须是真实 mTLS 连接——presence 事件的来源是 CONNECT 本身，tap 连上去不产出
任何连接事件。

只用标准库，理由同 session.py。
"""

import base64
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from crossnode import drain_until_ready, recv, send, ws_connect  # noqa: E402
from session import device_connect  # noqa: E402


def collect(sub, want_client, deadline):
    """收 presence 消息，返回 {eventType: 负载}。

    只认 want_client 那台设备：通配符订阅会同时收到这套验收里别的设备
    （围栏、会话那几段）的上下线，而它们的时机取决于编排层。
    """
    got = {}
    while time.time() < deadline and len(got) < 2:
        msg = recv(sub, deadline)
        if msg is None:
            break
        if msg.get("op") != "message":
            continue
        topic = msg.get("topic", "")
        if not topic.startswith("$aws/events/presence/"):
            raise SystemExit("订阅 presence 却收到了 {}".format(topic))
        payload = base64.b64decode(msg.get("payload", ""))
        try:
            doc = json.loads(payload)
        except ValueError:
            raise SystemExit("presence 负载不是 JSON: {!r}".format(payload))
        if doc.get("clientId") != want_client:
            continue
        # 主题的最后一级必须与负载里的 eventType 一致：两者分别由主题前缀
        # 与负载字段给出，不一致说明映射写错了，而订阅方多半只看一个。
        kind = topic.split("/")[-2]
        if kind != doc.get("eventType"):
            raise SystemExit(
                "主题 {} 与 eventType {} 不一致".format(topic, doc.get("eventType")))
        got[kind] = doc
    return got


def main():
    sub_port, sub_token = sys.argv[1:3]
    host, mqtt_port, ca, cert, key, client_id = sys.argv[3:9]
    gossip_wait = float(sys.argv[9]) if len(sys.argv) > 9 else 2.5

    sub = ws_connect(sub_port, sub_token)
    if not drain_until_ready(sub, time.time() + 10):
        raise SystemExit("订阅端没有收到 ready")
    send(sub, {"op": "subscribe", "filter": "$aws/events/presence/+/+", "qos": 0})
    deadline = time.time() + 10
    while time.time() < deadline:
        msg = recv(sub, deadline)
        if msg is None:
            raise SystemExit("订阅没有得到应答")
        if msg.get("op") == "suback":
            break
        if msg.get("op") == "error":
            raise SystemExit("订阅 presence 主题被拒: " + str(msg))
    else:
        raise SystemExit("订阅没有得到 suback")

    # 等兴趣通告传到设备要连的那个节点。通告是周期性全量快照（CLU-075），
    # 没有"已送达"的回执可等；等不够的话设备那个节点算出的远端集合是空的，
    # presence 消息只投给它自己的本地订阅者，而这条用例会说"没收到"。
    time.sleep(gossip_wait)

    s, _ = device_connect(host, mqtt_port, ca, cert, key, client_id, clean=True)
    # 主动断开：disconnectReason 必须是 CLIENT_INITIATED_DISCONNECT，
    # 而不是 CONNECTION_LOST。两者的 MQTT 原因码是同一个，区别只在
    # broker 记下的那个标记位上（OBS-164）。
    s.sendall(bytes([0xE0, 0x00]))
    s.close()

    got = collect(sub, client_id, time.time() + 20)
    if "connected" not in got:
        raise SystemExit(
            "订阅端没有收到 connected：presence 事件没有跨节点"
            "（兴趣通告或 mesh 转发没生效）")
    if "disconnected" not in got:
        raise SystemExit("订阅端没有收到 disconnected")

    up, down = got["connected"], got["disconnected"]
    if not up.get("ipAddress"):
        raise SystemExit("connected 的 ipAddress 为空: {}".format(up))
    if up.get("sessionIdentifier") != down.get("sessionIdentifier"):
        raise SystemExit(
            "同一次会话的 sessionIdentifier 不同：{} / {}".format(
                up.get("sessionIdentifier"), down.get("sessionIdentifier")))
    # AWS 文档：同一次连接的两条消息带同一个 versionNumber（按连接递增，
    # 不是按事件）。这一条在跨节点那一档也要成立——两条消息由同一个节点
    # 产出，所以它钉的是「取的是 epoch 而不是某个按事件递增的量」。
    if up.get("versionNumber") != down.get("versionNumber"):
        raise SystemExit(
            "同一次连接的 versionNumber 不同：{} / {}".format(
                up.get("versionNumber"), down.get("versionNumber")))
    if up.get("thingName") != client_id:
        raise SystemExit(
            "thingName = {!r}，期望 {!r}".format(up.get("thingName"), client_id))
    if down.get("disconnectReason") != "CLIENT_INITIATED_DISCONNECT":
        raise SystemExit(
            "主动断开报的是 {}".format(down.get("disconnectReason")))
    if down.get("clientInitiatedDisconnect") is not True:
        raise SystemExit("clientInitiatedDisconnect 不是 true: {}".format(down))
    print("订阅端（另一个节点）收到了 {} 的上下线，sessionIdentifier {}".format(
        client_id, up.get("sessionIdentifier")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
