"""内置收发端 agent（agent 容器）的 Flask 外壳。

真正的 UDP 收发逻辑在 :mod:`app.endpoints`（不依赖 Flask，便于真实 UDP
端到端测试）：

* :class:`~app.endpoints.SampleSender`：按值班员指定的源端口绑定 UDP
  socket，构造样例报文，复制两份分别发往 console 的业务端口（实际上游）
  与镜像端口（旁路）。可模拟"遥测丢包"：清单里存在但根本不发出。
* :class:`~app.endpoints.Sink`：接收 console 聚合转发下来的 GSB2 聚合包，
  拆包后逐条登记原报文，证明业务转发不依赖抓包端。

HTTP：``/state``、``/send``、``/samples/<id>``，供 console 网页代理调用。
"""
from __future__ import annotations

import os

from flask import Flask, jsonify, request

from .endpoints import (AgentConfig, SampleSender, Sink, http_get_json,
                        http_post_json)

# 兼容历史导入路径（app.web 与既有测试仍可从 app.agent 取这些名字）。
__all__ = ["AgentConfig", "SampleSender", "Sink",
           "http_get_json", "http_post_json", "create_agent", "main"]


def create_agent(cfg: AgentConfig | None = None) -> Flask:
    cfg = cfg or AgentConfig(
        business_host=os.environ.get("CONSOLE_HOST", "console"),
        business_port=int(os.environ.get("BUSINESS_PORT", "9100")),
        mirror_host=os.environ.get("CONSOLE_HOST", "console"),
        mirror_port=int(os.environ.get("MIRROR_PORT", "9101")),
        sink_host="0.0.0.0",
        sink_port=int(os.environ.get("SINK_PORT", "9300")),
        http_port=int(os.environ.get("AGENT_PORT", "8081")),
    )
    app = Flask(__name__)
    sender = SampleSender(cfg)
    sink = Sink(cfg)
    sink.start()
    app.extensions["sender"] = sender
    app.extensions["sink"] = sink

    @app.get("/state")
    def state():
        return jsonify({"sender": sender.snapshot(),
                        "sink": sink.snapshot(),
                        "config": {"business_host": cfg.business_host,
                                   "business_port": cfg.business_port,
                                   "mirror_host": cfg.mirror_host,
                                   "mirror_port": cfg.mirror_port,
                                   "sink_port": cfg.sink_port}})

    @app.get("/samples")
    def samples():
        return jsonify({"samples": sender.list()})

    @app.get("/samples/<int:sample_id>")
    def sample(sample_id: int):
        rec = sender.get(sample_id)
        if rec is None:
            return jsonify({"error": "样例批次不存在"}), 404
        return jsonify(rec)

    @app.get("/sink")
    def sink_state():
        return jsonify(sink.snapshot())

    @app.post("/send")
    def send():
        body = request.get_json(silent=True) or {}
        try:
            rec = sender.send(
                round_token=int(body.get("round_token")),
                source_port=int(body.get("source_port")),
                count=int(body.get("count", 20)),
                payload_bytes=int(body.get("payload_bytes", 64)),
                gap_ms=float(body.get("gap_ms", 1.0)),
                skip_every=int(body.get("skip_every", 0)),
                skip_ids=[int(v) for v in (body.get("skip_ids") or [])],
            )
        except (TypeError, ValueError) as exc:
            return jsonify({"error": str(exc)}), 400
        return jsonify(rec)

    return app


def main() -> None:
    app = create_agent()
    port = int(os.environ.get("AGENT_PORT", "8081"))
    app.run(host="0.0.0.0", port=port, threaded=True, use_reloader=False)


if __name__ == "__main__":
    main()
