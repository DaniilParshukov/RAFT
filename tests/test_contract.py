"""Проверка клиентского API по контракту openapi_lock.json: схемы берутся прямо из файла.

Каждый ответ проверяется так:
- статус объявлен в контракте для этого пути и метода; на 307 — Location на тот же путь,
  клиент повторяет метод и тело по нему (фолловер всегда отвечает 307);
- Content-Type — application/json;
- тело проходит JSON-схему этого статуса.
Отдельно сверяется валидация запросов: сервер отвечает 422 ровно тогда, когда тело (или параметр)
не проходит схему запроса из контракта.
"""
import json
import uuid
from pathlib import Path
from typing import Any

import aiohttp
import pytest
import yarl

from raft import client_api
from tests.test_cluster import Cluster, api_url

pytestmark = pytest.mark.integration

CONTRACT = json.loads((Path(__file__).parent.parent / "openapi_lock.json").read_text(encoding="utf-8"))

# Ключевые слова JSON Schema, которые встречаются в контракте и не влияют на проверку
_META = {"title", "description", "format", "example"}
_CHECKED = {"$ref", "anyOf", "type", "required", "properties", "items",
            "minLength", "maximum", "exclusiveMinimum"}


# ---------- Мини-валидатор JSON Schema (ровно то подмножество, что есть в контракте) ----------

def _resolve(ref: str) -> dict:
    assert ref.startswith("#/"), ref
    node: Any = CONTRACT
    for part in ref[2:].split("/"):
        node = node[part]
    return node


def _type_ok(type_: str, value: Any) -> bool:
    if type_ == "object":
        return isinstance(value, dict)
    if type_ == "array":
        return isinstance(value, list)
    if type_ == "string":
        return isinstance(value, str)
    if type_ == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if type_ == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    raise AssertionError(f"тип {type_} не поддержан валидатором")


def schema_errors(schema: dict, value: Any, path: str = "$") -> list[str]:
    unknown = set(schema) - _META - _CHECKED
    assert not unknown, f"валидатор не знает ключевых слов {unknown} ({path})"

    if "$ref" in schema:
        return schema_errors(_resolve(schema["$ref"]), value, path)
    if "anyOf" in schema:
        if all(schema_errors(s, value, path) for s in schema["anyOf"]):
            return [f"{path}: не подходит ни под один вариант anyOf"]
        return []
    if "type" in schema and not _type_ok(schema["type"], value):
        return [f"{path}: ожидался {schema['type']}, получено {value!r}"]

    errors = []
    if isinstance(value, dict):
        for name in schema.get("required", []):
            if name not in value:
                errors.append(f"{path}: нет обязательного поля {name!r}")
        for name, sub in schema.get("properties", {}).items():
            if name in value:
                errors += schema_errors(sub, value[name], f"{path}.{name}")
    if isinstance(value, list) and "items" in schema:
        for i, item in enumerate(value):
            errors += schema_errors(schema["items"], item, f"{path}[{i}]")
    if isinstance(value, str) and len(value) < schema.get("minLength", 0):
        errors.append(f"{path}: строка короче {schema['minLength']}")
    if _type_ok("number", value):
        if "maximum" in schema and value > schema["maximum"]:
            errors.append(f"{path}: больше {schema['maximum']}")
        if "exclusiveMinimum" in schema and value <= schema["exclusiveMinimum"]:
            errors.append(f"{path}: не больше {schema['exclusiveMinimum']}")
    return errors


def operation(path: str, method: str) -> dict:
    return CONTRACT["paths"][path][method.lower()]


def request_schema(path: str) -> dict:
    return operation(path, "post")["requestBody"]["content"]["application/json"]["schema"]


def query_param_schema(path: str, name: str) -> dict:
    param = next(p for p in operation(path, "get")["parameters"] if p["name"] == name)
    assert param["in"] == "query" and param["required"]
    return param["schema"]


def test_validator_sanity():
    """Самопроверка валидатора на схемах контракта."""
    write_out = {"$ref": "#/components/schemas/HashtableWriteOutput"}
    assert schema_errors(write_out, {"leader_log_index": 3}) == []
    assert schema_errors(write_out, {"leader_log_index": True})
    assert schema_errors(write_out, {"leader_log_index": 1.5})
    assert schema_errors(write_out, {})
    read_out = {"$ref": "#/components/schemas/HashtablePostOutput"}
    assert schema_errors(read_out, {"key": "k", "value": None}) == []
    assert schema_errors(read_out, {"key": "k"})
    lock_in = request_schema("/lock")
    assert schema_errors(lock_in, {"key": "k", "owner_id": "o", "ttl": 86400}) == []
    assert schema_errors(lock_in, {"key": "k", "owner_id": "o", "ttl": 0})
    assert schema_errors(lock_in, {"key": "", "owner_id": "o", "ttl": 1})


def test_request_fields_match_contract():
    """Набор полей, которые проверяет сервер, совпадает с required в схемах запросов."""
    ours = {
        "/query": client_api.PUT_FIELDS,
        "/cas": client_api.CAS_FIELDS,
        "/lock": client_api.LOCK_FIELDS,
        "/release": client_api.RELEASE_FIELDS,
    }
    for path, fields in ours.items():
        schema = _resolve(request_schema(path)["$ref"])
        assert set(fields) == set(schema["required"]) == set(schema["properties"]), path


# ---------- HTTP-клиент, сверяющий каждый ответ с контрактом ----------

class ContractClient:
    def __init__(self, session: aiohttp.ClientSession, cluster: Cluster):
        self.session = session
        self.cluster = cluster
        self.seen: set[tuple[str, str, int]] = set()

    async def request(self, node_id: str, method: str, path: str, *,
                      json_body: Any = None, raw: bytes | None = None,
                      params: dict | None = None) -> tuple[int, Any]:
        kwargs: dict = {"params": params, "allow_redirects": False}
        if raw is not None:
            kwargs["data"] = raw
            kwargs["headers"] = {"Content-Type": "application/json"}
        elif method == "POST":
            kwargs["json"] = json_body
        url = api_url(self.cluster, node_id, path)
        for _ in range(3):
            async with self.session.request(method, url, **kwargs) as resp:
                status = resp.status
                content_type = resp.content_type
                location = resp.headers.get("Location")
                text = await resp.text()
            responses = operation(path, method)["responses"]
            assert str(status) in responses, (
                f"{method} {path}: статус {status} не объявлен в контракте ({sorted(responses)}), тело {text}")
            if status != 307:
                break
            # 307: Location (uri) на тот же путь, повторяем тот же метод и тело
            self.seen.add((method, path, status))
            assert location is not None and location.startswith("http"), location
            assert yarl.URL(location).path == path, location
            url, kwargs["params"] = location, None
        else:
            raise AssertionError(f"{method} {path}: цепочка 307 не закончилась")
        body = json.loads(text)

        assert content_type == "application/json", f"{method} {path} {status}: {content_type}"
        schema = responses[str(status)]["content"]["application/json"]["schema"]
        errors = schema_errors(schema, body)
        assert not errors, f"{method} {path} {status}: тело {body} не по схеме: {errors}"
        self.seen.add((method, path, status))
        return status, body

    async def post(self, node_id: str, path: str, body: Any) -> tuple[int, Any]:
        return await self.request(node_id, "POST", path, json_body=body)

    async def get(self, node_id: str, key: str) -> tuple[int, Any]:
        return await self.request(node_id, "GET", "/query", params={"key": key})


@pytest.fixture
async def contract_cluster():
    cluster = Cluster(3)
    await cluster.start_all()
    leader = await cluster.wait_for_leader()
    follower = next(n.id for n in cluster.nodes() if n is not leader)
    async with aiohttp.ClientSession() as session:
        yield ContractClient(session, cluster), leader.id, follower
    await cluster.stop_all()


def unique(prefix: str) -> str:
    return f"{prefix}:{uuid.uuid4().hex}"


# ---------- Сценарии по каждому пути ----------

@pytest.mark.parametrize("via", ["leader", "follower"])
async def test_query_contract(contract_cluster, via):
    api, leader, follower = contract_cluster
    node = leader if via == "leader" else follower
    key = unique("__bench_healthcheck__")

    if via == "follower":
        async with api.session.post(api_url(api.cluster, node, "/query"), json={"key": key, "value": 0},
                                    allow_redirects=False) as resp:
            assert resp.status == 307
            assert resp.headers["Location"] == api_url(api.cluster, leader, "/query")

    # Ключ как у бенча преподавателя: запись через ноду и чтение со всех нод
    status, body = await api.post(node, "/query", {"key": key, "value": "round-1"})
    assert status == 200
    index = body["leader_log_index"]
    for node_id in api.cluster.ids:
        assert await api.get(node_id, key) == (200, {"key": key, "value": "round-1"})

    # Индекс растёт с каждой записью
    status, body = await api.post(node, "/query", {"key": key, "value": "round-2"})
    assert status == 200 and body["leader_log_index"] > index

    # Любой JSON, включая null: сохранённый null — это 200, а не 404
    for value in [None, 0, False, 1.5, "", [], {}, [1, {"a": None}], {"x": {"y": [True]}}]:
        assert (await api.post(node, "/query", {"key": key, "value": value}))[0] == 200
        assert await api.get(node, key) == (200, {"key": key, "value": value})

    # Отсутствующий ключ — 404 not_found
    assert await api.get(node, unique("missing")) == (404, {"error": "not_found"})


@pytest.mark.parametrize("via", ["leader", "follower"])
async def test_cas_contract(contract_cluster, via):
    api, leader, follower = contract_cluster
    node = leader if via == "leader" else follower
    key = unique("cas")

    # Отсутствующий ключ не создаётся
    assert await api.post(node, "/cas", {"key": key, "expected": None, "new": 1}) == (
        404, {"error": "not_found"})
    assert await api.get(node, key) == (404, {"error": "not_found"})

    await api.post(node, "/query", {"key": key, "value": {"a": 1, "b": [1, 2]}})
    # Порядок полей объекта не важен
    status, _ = await api.post(node, "/cas", {"key": key, "expected": {"b": [1, 2], "a": 1}, "new": True})
    assert status == 200
    # Логические значения отличаются от чисел
    assert await api.post(node, "/cas", {"key": key, "expected": 1, "new": 2}) == (
        412, {"error": "mismatch"})
    assert await api.get(node, key) == (200, {"key": key, "value": True})
    # Порядок элементов массива важен
    await api.post(node, "/query", {"key": key, "value": [1, 2]})
    assert (await api.post(node, "/cas", {"key": key, "expected": [2, 1], "new": 0}))[0] == 412
    # expected=null совпадает только с сохранённым null
    assert (await api.post(node, "/cas", {"key": key, "expected": None, "new": 0}))[0] == 412
    await api.post(node, "/query", {"key": key, "value": None})
    assert (await api.post(node, "/cas", {"key": key, "expected": None, "new": "x"}))[0] == 200
    assert await api.get(node, key) == (200, {"key": key, "value": "x"})


@pytest.mark.parametrize("via", ["leader", "follower"])
async def test_lease_contract(contract_cluster, via):
    api, leader, follower = contract_cluster
    node = leader if via == "leader" else follower
    key = unique("lock")
    owner, other = uuid.uuid4().hex, uuid.uuid4().hex

    assert (await api.post(node, "/lock", {"key": key, "owner_id": owner, "ttl": 30}))[0] == 200
    # Продление своей аренды
    assert (await api.post(node, "/lock", {"key": key, "owner_id": owner, "ttl": 86400}))[0] == 200
    # Чужой владелец
    assert await api.post(node, "/lock", {"key": key, "owner_id": other, "ttl": 30}) == (
        412, {"error": "lease_held"})
    assert await api.post(node, "/release", {"key": key, "owner_id": other}) == (
        412, {"error": "owner_retired"})
    # Пространства имён аренд и KV независимы
    assert await api.get(node, key) == (404, {"error": "not_found"})

    assert (await api.post(node, "/release", {"key": key, "owner_id": owner}))[0] == 200
    # Освобождённый токен повторно не принимается
    assert await api.post(node, "/release", {"key": key, "owner_id": owner}) == (
        412, {"error": "owner_retired"})
    assert await api.post(node, "/lock", {"key": key, "owner_id": owner, "ttl": 30}) == (
        412, {"error": "owner_retired"})
    # Ключ свободен для нового владельца
    assert (await api.post(node, "/lock", {"key": key, "owner_id": other, "ttl": 0.5}))[0] == 200


# ---------- Валидация запросов: 422 ровно тогда, когда тело не по схеме ----------

_BAD_TYPES = [None, 0, 1.5, True, [], {}, ["x"]]


def _body_variants(fields: dict[str, list]) -> list[Any]:
    """Корректное тело, тела без каждого поля, с каждым полем неправильного типа и граничные значения."""
    base = {name: values[0] for name, values in fields.items()}
    variants: list[Any] = [base, [], "text", None, 1]
    for name, values in fields.items():
        variants.append({k: v for k, v in base.items() if k != name})
        for value in values[1:] + _BAD_TYPES:
            variants.append({**base, name: value})
    variants.append({**base, "extra": 1})  # лишние поля допустимы
    return variants


_REQUEST_CASES = {
    "/query": {"key": ["k", ""], "value": [1]},
    "/cas": {"key": ["k", ""], "expected": [1], "new": [2]},
    "/lock": {"key": ["k", ""], "owner_id": ["o", ""],
              "ttl": [1, 86400, 86400.0001, 1e-9, 0, -1, "5"]},
    "/release": {"key": ["k", ""], "owner_id": ["o", ""]},
}


@pytest.mark.parametrize("path", list(_REQUEST_CASES))
async def test_request_validation_matches_schema(contract_cluster, path):
    api, leader, _ = contract_cluster
    schema = request_schema(path)
    for body in _body_variants(_REQUEST_CASES[path]):
        valid = not schema_errors(schema, body)
        status, response = await api.post(leader, path, body)
        assert (status != 422) == valid, f"{path} {body!r}: {status} {response}"
        if status == 422:
            assert response["detail"], response

    # Невалидный JSON
    status, response = await api.request(leader, "POST", path, raw=b"{not json")
    assert status == 422 and response["detail"][0]["loc"] == ["body"]


async def test_get_query_param_validation(contract_cluster):
    api, leader, follower = contract_cluster
    schema = query_param_schema("/query", "key")
    for key in ["", "k", " ", "ключ", "a:b/c?d=e&f"]:
        status, _ = await api.get(follower, key)
        assert (status != 422) == (not schema_errors(schema, key)), repr(key)
    status, response = await api.request(leader, "GET", "/query")
    assert status == 422 and response["detail"][0]["loc"] == ["query", "key"]


async def test_no_quorum_errors_are_declared(contract_cluster):
    """Без кворума все операции отвечают объявленными в контракте 503."""
    api, leader, follower = contract_cluster
    await api.post(leader, "/query", {"key": "k", "value": 1})
    for node_id in [n for n in api.cluster.ids if n != leader]:
        await api.cluster.kill(node_id)

    assert await api.post(leader, "/query", {"key": "k", "value": 2}) == (503, {"error": "apply_timeout"})
    assert await api.post(leader, "/cas", {"key": "k", "expected": 1, "new": 2}) == (
        503, {"error": "apply_timeout"})
    assert await api.get(leader, "k") == (503, {"error": "leader_unknown"})
    status, body = await api.post(leader, "/lock", {"key": "l", "owner_id": "o", "ttl": 5})
    assert status == 503 and body["error"] in {"apply_timeout", "leader_unknown", "leader_not_ready"}
