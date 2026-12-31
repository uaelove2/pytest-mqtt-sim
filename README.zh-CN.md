# pytest-mqtt-sim

用 pytest 模拟 MQTT 设备——不需要真机、不需要外部 broker，也不用靠 `sleep` 拼凑测试。

IoT 集成测试通常依赖真实硬件：想让设备掉线、断网或重复上报，要么做不到，要么很慢。
`pytest-mqtt-sim` 把这些场景变成普通的 pytest 用例：

- **内置进程内 MQTT broker**，随测试自动启动，无需额外安装或常驻服务；
- **`mqtt_device` fixture**：模拟设备，支持 `connect / disconnect(abrupt) / reconnect / publish / heartbeat / subscribe / wait_for_message`；
- **YAML 场景文件**：把一整段设备生命周期（上线、心跳、重复上报、异常断连、重连）写成可复用场景；
- **断言助手**：`assert_published` / `assert_not_published` 等待消息，失败时打印已观察到的 topic 与 payload。

English documentation: [README.md](README.md)。

## 安装

```bash
pip install pytest-mqtt-sim
```

插件通过 `pytest11` 入口自动注册，要求 Python 3.9+，依赖 `pytest`、`paho-mqtt`、`PyYAML`。

## 快速开始

```python
# tests/test_feeder.py
from pytest_mqtt_sim import assert_published


def test_feeder_reports_status(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()

    device.publish("devices/feeder-001/status", {"state": "online", "battery": 87}, qos=1)

    assert_published(mqtt_broker, "devices/feeder-001/status", {"state": "online"})
```

直接运行 `pytest` 即可，测试结束后 broker 与设备都会自动清理。

### 模拟不稳定硬件

```python
def test_device_survives_abrupt_disconnect(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()
    device.publish("devices/feeder-001/status", {"state": "online"})

    device.disconnect(abrupt=True)   # 不发 DISCONNECT，直接关闭 TCP 连接
    device.reconnect()

    device.publish("devices/feeder-001/status", {"state": "reconnected"})
    assert_published(mqtt_broker, "devices/feeder-001/status", {"state": "reconnected"})
```

```python
def test_duplicate_report_is_detected(mqtt_device, mqtt_broker):
    device = mqtt_device("feeder-001").connect()

    # 同一载荷连续发两次，模拟超时重传
    device.publish("devices/feeder-001/report", {"portion": 2}, duplicate=True)

    assert_published(mqtt_broker, "devices/feeder-001/report", count=2)
```

## YAML 场景

```yaml
# scenarios/online_offline.yaml
device:
  client_id: feeder-002
steps:
  - connect
  - subscribe: devices/{client_id}/command
  - publish:
      topic: devices/{client_id}/status
      payload: {state: online, battery: 87}
      qos: 1
  - duplicate:
      topic: devices/{client_id}/status
      payload: {state: online, battery: 87}
      times: 2
  - heartbeat:
      interval: 0.05
      count: 2
  - disconnect: abrupt
  - delay: 0.05
  - reconnect
  - publish:
      topic: devices/{client_id}/status
      payload: {state: reconnected, battery: 86}
```

```python
def test_online_offline(mqtt_scenario, mqtt_broker):
    device = mqtt_scenario("scenarios/online_offline.yaml")

    assert device.connected
    assert_published(mqtt_broker, "devices/feeder-002/status", {"state": "online"}, count=3)
    assert_published(mqtt_broker, "devices/feeder-002/status", {"state": "reconnected"})
```

任意字符串选项里的 `{client_id}` 会被替换为设备的 client id；相对路径先相对当前测试文件
所在目录查找，再相对工作目录查找。

### 支持的步骤

| 步骤 | 示例 | 作用 |
| --- | --- | --- |
| `connect` | `- connect` | 连接并等待 CONNACK |
| `disconnect` | `- disconnect: abrupt` / `- disconnect` | 异常断连（关闭 socket）或优雅断开；`{abrupt: true}` 亦可 |
| `reconnect` | `- reconnect` | 需要时先断开，再重新连接 |
| `publish` | `- publish: {topic: t, payload: {a: 1}, qos: 1}` | 发布 JSON / 字符串 / 原始载荷 |
| `duplicate` | `- duplicate: {topic: t, payload: {a: 1}, times: 2}` | 将同一载荷重复发布 `times` 次 |
| `heartbeat` | `- heartbeat: {topic: t, interval: 0.5, count: 3}` | 发布带 `seq`、`ts` 的心跳 |
| `subscribe` | `- subscribe: t` 或 `- subscribe: {topic: t, qos: 1}` | 订阅并等待 SUBACK |
| `wait_message` | `- wait_message: {topic: t, payload: {a: 1}, timeout: 3}` | 等待匹配的消息 |
| `delay` | `- delay: 0.2` | 延时指定秒数 |

步骤写成一个字符串（`connect`）或单键映射。未知步骤、缺少 `topic` 或步骤执行失败都会抛出
带步骤编号的 `ScenarioError`。

## Fixture 与命令行选项

| Fixture | 作用域 | 说明 |
| --- | --- | --- |
| `mqtt_broker` | session | 当前 broker 的句柄；`.published` / `.messages(topic=...)` 查看记录的消息，另有 `.wait_for_message(...)`、`.client_ids()`、`.disconnect_client(client_id)`、`.clear()` |
| `mqtt_device` | function | 工厂：`mqtt_device(client_id=None, *, keepalive=30, connect_timeout=5.0, heartbeat_topic=None)` |
| `run_scenario` | function | `run_scenario(device, scenario)`，`scenario` 可为路径、带 `steps` 的映射或步骤列表 |
| `mqtt_scenario` | function | `mqtt_scenario(scenario)` 按 `device` 段创建并连接设备、执行全部步骤，返回设备 |

```text
--mqtt-broker HOST:PORT   使用已有的 MQTT broker，而不是内置的进程内 broker
```

默认每个 pytest 会话在 `127.0.0.1` 的随机端口启动独立 broker。指定 `--mqtt-broker` 时，
插件会用一个只订阅 `#` 的观察者客户端记录消息，以支持 `assert_published`。
`disconnect_client()` 仅内置 broker 可用；模拟设备的断连、重连、重复上报、心跳在两种模式下都可用。

## 断言

```python
from pytest_mqtt_sim import assert_not_published, assert_published

assert_published(broker, topic, payload=None, *, timeout=2.0, count=None)
assert_not_published(broker, topic, payload=None, *, timeout=0.3)
```

- `topic` 支持 MQTT 通配符 `+` 与 `#`；
- `payload=None` 匹配任意载荷；字符串/字节按字面比较（字符串还会按 JSON 解析后比较）；字典按 JSON 子集匹配，`{"state": "online"}` 可匹配 `{"state": "online", "battery": 87}`；
- `count` 要求匹配消息数恰好等于该值；
- 失败时列出最近观察到的消息。

## 直接使用 Python API

```python
from pytest_mqtt_sim import MQTTBroker, SimulatedDevice, assert_published

with MQTTBroker() as broker:
    device = SimulatedDevice("feeder-001", broker.host, broker.port).connect()
    device.publish("devices/feeder-001/status", {"state": "online"})
    assert_published(broker, "devices/feeder-001/status", {"state": "online"})
    device.close()
```

## 内置 broker 的范围与限制

内置 broker 只实现模拟设备所需的 MQTT 3.1.1 子集：CONNECT/CONNACK、SUBSCRIBE/SUBACK、
UNSUBSCRIBE/UNSUBACK、PINGREQ/PINGRESP、DISCONNECT，QoS 0/1 发布（QoS 1 回 PUBACK）与保留消息，
支持 `+` / `#` 通配符，下发给订阅者的消息统一按 QoS 0 投递。

不支持 TLS、认证、遗嘱消息、QoS 2、会话与持久化，也不适合暴露在不可信网络；它默认只监听
`127.0.0.1`，用于让测试稳定可重复，不替代生产环境的 Mosquitto / EMQX。

## 示例

`examples/` 下有三组可直接运行的示例：

```bash
pytest examples
```

1. `test_01_publish_status.py`：状态上报与重复上报；
2. `test_02_scenario_yaml.py` + `scenarios/online_offline.yaml`：YAML 生命周期场景；
3. `test_03_command_roundtrip.py`：App 下发指令，设备回 ack。

## 开发与测试

```bash
pip install -e ".[test]"
pytest tests      # 102 个测试用例
pytest examples   # 示例
```

CI 在 Linux 与 Windows 上使用 Python 3.10–3.13 运行测试与示例。

## 许可证

MIT © 2026 Zuhang Lai
