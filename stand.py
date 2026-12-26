"""Помощник для прогона на стенде: проверяет сеть, запускает ноды и подсказывает, что нажать в боте.

.venv\\Scripts\\python stand.py              спросит режим
.venv\\Scripts\\python stand.py direct
.venv\\Scripts\\python stand.py toxiproxy

RPC и клиентский API каждой ноды работают на одном порту (8001, 8002, ...), как ждёт стенд.
Ctrl+C останавливает ноды.
"""
import argparse
import base64
import ctypes
import json
import os
import re
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
import winreg
from pathlib import Path

ROOT = Path(__file__).resolve().parent
WORK = Path(tempfile.gettempdir()) / "raft_stand"
SAVED_PROXIES = WORK / "proxies.txt"
RULE = "RAFT"


class Problem(Exception):
    """Дальше идти нельзя: текст объясняет, что не так и что сделать."""


def say(mark: str, text: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} {mark} {text}", flush=True)


def ok(text): say("[ OK ]", text)
def info(text): say("[ .. ]", text)
def warn(text): say("[ !! ]", text)
def todo(text): say("[СДЕЛАЙ]", text)


# ---------- Разбор текста (без побочных эффектов) ----------

def parse_instruction(text: str) -> tuple[set[str], dict[int, dict[int, str]]]:
    """Сообщение бота «Toxiproxy · настройка Raft» -> (свои IP, {порт ноды: {порт пира: "host:port"}})."""
    own_ips, links, current = set(), {}, None
    for line in text.splitlines():
        own = re.search(r"адрес:\s*([\d.]+):(\d+)", line)
        if own:
            own_ips.add(own[1])
            current = int(own[2])
            links.setdefault(current, {})
            continue
        link = re.search(r"ID\s*(\d+)\s*(?:→|->)\s*([\w.-]+:\d+)", line)
        if link and current is not None:
            links[current][int(link[1])] = link[2]
    return own_ips, links


def links_complete(links: dict[int, dict[int, str]], ports: list[int]) -> bool:
    return all(set(links.get(p, {})) == set(ports) - {p} for p in ports)


def parse_access(line: str) -> tuple[str, str, str, int] | None:
    """Строка лога ноды о запросе -> (адрес клиента, метод, путь, код)."""
    m = re.search(r'\] (\S+) "(\w+) (\S+) HTTP/[\d.]+" (\d{3}) ', line)
    return (m[1], m[2], m[3], int(m[4])) if m else None


# Каждый RPC через прокси проходит Wi-Fi несколько раз. С обычными 100 мс ответы не успевают,
# соединения рвутся, новые открываются ещё дольше, и лидер не выбирается
PROXY_TIMINGS = {"RPC_TIMEOUT": "0.5", "ELECTION_TIMEOUT_MIN": "2.0", "ELECTION_TIMEOUT_MAX": "4.0",
                 # Стенд видит байты, только когда соединение закрывается
                 "RPC_CONNECTION_LIFETIME": "1.0"}


def node_env(port: int, ports: list[int], ip: str, links: dict[int, dict[int, str]] | None) -> dict[str, str]:
    others = [p for p in ports if p != port]
    return {
        "NODE_ID": str(port), "HOST": "0.0.0.0", "PORT": str(port), "API_PORT": str(port),
        "PEERS": ",".join(f"{p}=http://{links[port][p] if links else f'127.0.0.1:{p}'}" for p in others),
        "PEER_API": ",".join(f"{p}=http://{ip}:{p}" for p in others),
        **(PROXY_TIMINGS if links else {}),
    }


def _rule_fields(rule: str) -> dict[str, list[str]]:
    fields: dict[str, list[str]] = {}
    for part in rule.split("|"):
        name, sep, value = part.partition("=")
        if sep:
            fields.setdefault(name, []).append(value)
    return fields


def opened_ports(rules: list[str]) -> set[int]:
    """TCP-порты, открытые нашими правилами: включены, для всех профилей, программ и адресов."""
    opened = set()
    for f in map(_rule_fields, rules):
        if (f.get("Name") != [RULE] or f.get("Action") != ["Allow"] or f.get("Active") != ["TRUE"]
                or f.get("Dir") != ["In"] or f.get("Protocol") != ["6"]
                or {"Profile", "App", "RA4", "LA4"} & f.keys()):
            continue
        for value in f.get("LPort", []) + f.get("LPort2_10", []):
            a, _, b = value.partition("-")
            if a.isdigit():
                opened.update(range(int(a), int(b or a) + 1))
    return opened


def blocked_python(rules: list[str]) -> list[str]:
    """Программы Python, для которых входящие соединения запрещены."""
    return sorted({f["App"][0] for f in map(_rule_fields, rules)
                   if f.get("Action") == ["Block"] and f.get("Active") == ["TRUE"] and f.get("Dir") == ["In"]
                   and "python" in f.get("App", [""])[0].lower()})


# ---------- Windows ----------

def powershell(script: str, timeout: float = 40) -> str:
    script = "[Console]::OutputEncoding=[Text.Encoding]::UTF8; $ProgressPreference='SilentlyContinue'; " + script
    encoded = base64.b64encode(script.encode("utf-16-le")).decode()
    r = subprocess.run(["powershell.exe", "-NoProfile", "-EncodedCommand", encoded],
                       capture_output=True, timeout=timeout)
    return r.stdout.decode("utf-8", "replace").strip()


def ps_list(script: str) -> list:
    out = powershell(f"ConvertTo-Json -Compress -Depth 4 -InputObject @({script})")
    return json.loads(out) if out else []


def lan_addresses() -> list[dict]:
    """Физические адаптеры со шлюзом: VPN и виртуальные сети сюда не попадают."""
    return ps_list(
        "Get-NetAdapter -Physical | Where-Object Status -eq 'Up' | ForEach-Object { "
        "$c = Get-NetIPConfiguration -InterfaceIndex $_.ifIndex; if ($c.IPv4DefaultGateway -and $c.IPv4Address) { "
        "[pscustomobject]@{name=$_.Name; ip=@($c.IPv4Address)[0].IPAddress; gw=@($c.IPv4DefaultGateway)[0].NextHop; "
        "net=[string]$c.NetProfile.Name} } }")


def source_ip(target: str) -> str | None:
    """С какого своего адреса система пойдёт к target (пакеты не отправляются)."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        try:
            s.connect((target, 9))
            return s.getsockname()[0]
        except OSError:
            return None


def pick_address(wanted: str | None) -> dict:
    found = lan_addresses()
    if wanted:
        for a in found:
            if a["ip"] == wanted:
                return a
        raise Problem(f"Адреса {wanted} нет среди подключённых сетей: {[a['ip'] for a in found]}")
    if not found:
        raise Problem("Нет подключения к сети. Подключись к Wi-Fi стенда и запусти скрипт снова.")
    if len(found) == 1:
        return found[0]
    for i, a in enumerate(found, 1):
        print(f"  {i}. {a['ip']} - {a['name']}, сеть {a['net']}")
    while True:
        answer = input("Какая сеть общая со стендом? Номер: ").strip()
        if answer.isdigit() and 1 <= int(answer) <= len(found):
            return found[int(answer) - 1]


def wait_vpn_off(ip: str, targets: list[str]) -> None:
    told = False
    while True:
        captured = [t for t in targets if source_ip(t) != ip]
        if not captured:
            ok("VPN не перехватывает локальную сеть")
            return
        if not told:
            warn(f"Трафик к {captured[0]} идёт не через Wi-Fi: мешает VPN (или стенд в другой сети)")
            todo("Выключи VPN на ноутбуке, бота открой на телефоне. Жду, продолжу сам...")
            told = True
        time.sleep(1)


def firewall_rules() -> list[str]:
    """Правила из реестра: Get-NetFirewallRule без прав администратора отвечает «Access is denied»."""
    path = r"SYSTEM\CurrentControlSet\Services\SharedAccess\Parameters\FirewallPolicy\FirewallRules"
    with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, path) as key:
        return [str(winreg.EnumValue(key, i)[1]) for i in range(winreg.QueryInfoKey(key)[1])]


def check_firewall(ports: list[int]) -> None:
    if not set(ports) <= opened_ports(firewall_rules()):
        todo("Сейчас Windows спросит права администратора, чтобы открыть порты. Нажми «Да»")
        rule = (f"New-NetFirewallRule -DisplayName '{RULE}' -Direction Inbound -Protocol TCP "
                f"-LocalPort {','.join(map(str, ports))} -Action Allow -Profile Any")
        encoded = base64.b64encode(rule.encode("utf-16-le")).decode()
        try:
            powershell("Start-Process powershell.exe -Verb RunAs -WindowStyle Hidden -Wait "
                       f"-ArgumentList '-NoProfile','-EncodedCommand','{encoded}'", timeout=120)
        except subprocess.TimeoutExpired:
            pass
        if not set(ports) <= opened_ports(firewall_rules()):
            raise Problem("Порты не открыты. Запусти скрипт снова и нажми «Да» или выполни в PowerShell "
                          f"от имени администратора:\n  {rule}")
    ok(f"Порты {ports[0]}-{ports[-1]} открыты в брандмауэре")

    # Запрещающее правило сильнее разрешающего: Windows создаёт его при отказе в окне «Разрешить доступ?»
    ours = [a for a in blocked_python(firewall_rules()) if a.lower() in {sys.executable.lower(), sys._base_executable.lower()}]
    if ours:
        raise Problem("Брандмауэр запрещает входящие соединения для Python, на котором работают ноды: стенд их не увидит.\n"
                      "Выполни в PowerShell от имени администратора и запусти скрипт снова:\n  "
                      + "\n  ".join(f"Get-NetFirewallApplicationFilter -Program '{a}' | Get-NetFirewallRule | "
                                    "Where-Object { $_.Action -eq 'Block' -and $_.Direction -eq 'Inbound' } | "
                                    "Disable-NetFirewallRule" for a in ours))


def free_ports_for_nodes(ports: list[int]) -> None:
    """Останавливает старые ноды этого проекта; чужие программы не трогает."""
    listen = ",".join(map(str, ports))
    query = (f"Get-NetTCPConnection -State Listen -ErrorAction SilentlyContinue | Where-Object {{ $_.LocalPort -in {listen} }} | "
             "Sort-Object OwningProcess -Unique | ForEach-Object { "
             "$p = Get-CimInstance Win32_Process -Filter \"ProcessId=$($_.OwningProcess)\"; "
             "[pscustomobject]@{port=$_.LocalPort; id=$_.OwningProcess; cmd=[string]$p.CommandLine} }")
    for p in ps_list(query):
        if str(ROOT).lower() in p["cmd"].lower() and re.search(r"-m raft\s*$", p["cmd"]):
            info(f"Останавливаю старую ноду на порту {p['port']}")
            subprocess.run(["taskkill", "/F", "/PID", str(p["id"])], capture_output=True)
        else:
            raise Problem(f"Порт {p['port']} занят другой программой (PID {p['id']}): {p['cmd'] or 'неизвестно'}. "
                          "Закрой её и запусти скрипт снова.")
    deadline = time.monotonic() + 5
    while ps_list(query):
        if time.monotonic() > deadline:
            raise Problem("Старые ноды не остановились. Закрой их окна и запусти скрипт снова.")
        time.sleep(0.3)


# ---------- Toxiproxy ----------

def ask_instruction(ports: list[int]) -> tuple[set[str], dict[int, dict[int, str]]]:
    todo("В боте: «Мой кластер» -> «📖 Toxiproxy», скопируй всё сообщение на ноутбук (VPN пока можно не выключать)")
    while True:
        saved = SAVED_PROXIES.exists()
        input("Скопировал? Нажми Enter" + (" (без копирования возьму адреса с прошлого раза): " if saved else ": "))
        text = powershell("Get-Clipboard -Raw")
        own, links = parse_instruction(text)
        if not links_complete(links, ports) and saved:
            own, links = parse_instruction(SAVED_PROXIES.read_text(encoding="utf-8"))
            text = None
            info("В буфере нет инструкции, беру сохранённые адреса")
        if links_complete(links, ports):
            if text:
                SAVED_PROXIES.write_text(text, encoding="utf-8")
            for p in ports:
                print(f"    узел {p}: " + ", ".join(f"{q} через {a}" for q, a in sorted(links[p].items())))
            return own, links
        warn(f"Не вижу адресов прокси для узлов {ports}. Нужно сообщение целиком, от «Узел 1» до последнего узла")


def wait_proxies(addresses: list[str]) -> None:
    told = False
    while True:
        closed = []
        for address in addresses:
            host, port = address.rsplit(":", 1)
            try:
                socket.create_connection((host, int(port)), timeout=1).close()
            except OSError:
                closed.append(address)
                break
        if not closed:
            ok("Прокси созданы и доступны")
            return
        if not told:
            info(f"Прокси {closed[0]} пока не отвечает: их создают, когда подходит очередь")
            todo("В боте: /new -> Toxiproxy -> выбери тесты. Жду создания прокси...")
            info("Если бот уже пишет, что прокси созданы, сверь адреса с инструкцией прогона и проверь, что сеть та же")
            told = True
        time.sleep(2)


# ---------- Ноды ----------

class Nodes:
    def __init__(self, ports: list[int], ip: str, links):
        self.ports, self.procs, self.logs = ports, {}, {}
        self.dir = WORK / time.strftime("logs-%m%d-%H%M%S")  # логи прошлых запусков сохраняются
        self.dir.mkdir()
        info(f"Логи нод: {self.dir}")
        for p in ports:
            path = self.dir / f"node{p}.log"
            with open(path, "wb") as out:
                self.procs[p] = subprocess.Popen(
                    [sys.executable, "-m", "raft"], cwd=ROOT, stdin=subprocess.DEVNULL, stdout=out, stderr=out,
                    env={**os.environ, **node_env(p, ports, ip, links), "PYTHONIOENCODING": "utf-8"})
            self.logs[p] = open(path, encoding="utf-8", errors="replace")

    def check_alive(self) -> None:
        for p, proc in self.procs.items():
            if proc.poll() is not None:
                path = self.dir / f"node{p}.log"
                lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
                tail = "\n".join([x for x in lines if '"GET /status ' not in x][-12:])  # без наших опросов
                raise Problem(f"Узел {p} упал. Конец лога {path}:\n{tail}")

    def statuses(self) -> dict[int, dict]:
        result = {}
        for p in self.ports:
            try:
                with _opener.open(f"http://127.0.0.1:{p}/status", timeout=1) as r:
                    result[p] = json.load(r)
            except (OSError, ValueError):
                pass
        return result

    def new_requests(self) -> list[tuple[str, str, str, int]]:
        requests = []
        for p, f in self.logs.items():
            for line in f.readlines():
                if " NET " in line:
                    print(f"    [узел {p}] {line.strip()}", flush=True)
                elif r := parse_access(line):
                    requests.append(r)
        return requests

    def stop(self) -> None:
        for proc in self.procs.values():
            proc.terminate()
        for proc in self.procs.values():
            proc.wait(timeout=10)
        for f in self.logs.values():
            f.close()


_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))  # системный прокси не нужен


def agreed_leader(statuses: dict[int, dict], count: int) -> tuple[str, int] | None:
    """(лидер, терм), если все ноды отвечают и согласны, иначе None."""
    views = {(s["leader_id"], s["term"]) for s in statuses.values()}
    leaders = [s for s in statuses.values() if s["role"] == "leader"]
    if len(statuses) == count and len(views) == 1 and len(leaders) == 1:
        return leaders[0]["id"], leaders[0]["term"]
    return None


def wait_cluster(nodes: Nodes, toxiproxy: bool, timeout: float = 25) -> None:
    """Ждёт лидера, который продержался 3 секунды."""
    deadline, since, last, terms = time.monotonic() + timeout, 0.0, None, 0
    while time.monotonic() < deadline:
        nodes.check_alive()
        statuses = nodes.statuses()
        terms = max((s["term"] for s in statuses.values()), default=0)
        current = agreed_leader(statuses, len(nodes.ports))
        if current != last:
            last, since = current, time.monotonic()
        if current and time.monotonic() - since >= 3:
            ok(f"Кластер собран: лидер {current[0]}, терм {current[1]}")
            return
        time.sleep(0.3)
    reason = (" Проверь, что адреса прокси совпадают с инструкцией этого прогона. Если совпадают, сеть до стенда "
              "слишком медленная: нода ждёт ответа соседа " + PROXY_TIMINGS["RPC_TIMEOUT"] + " с."
              if toxiproxy else f" Логи нод: {WORK}")
    raise Problem(f"Ноды не смогли выбрать постоянного лидера за {timeout:.0f} с (терм дошёл до {terms}).{reason}")


def monitor(nodes: Nodes, ip: str, targets: list[str], toxiproxy: bool) -> None:
    started = time.monotonic()
    seen, last_request, total, warned_silence, idle_told = set(), 0.0, 0, False, False
    leader, unknown_paths, network_ok = None, set(), True
    while True:
        time.sleep(1)
        now = time.monotonic()
        nodes.check_alive()

        for client, method, path, code in nodes.new_requests():
            if client in ("127.0.0.1", ip):
                continue
            total, last_request = total + 1, now
            if client not in seen:
                seen.add(client)
                ok(f"Есть запросы снаружи, от {client}: сеть и порты в порядке")
            bare = path.split("?")[0]
            if code in (404, 405) and bare not in ("/query", "/cas", "/favicon.ico") and bare not in unknown_paths:
                unknown_paths.add(bare)
                warn(f"{client} просит {method} {bare}, а у нод такого адреса нет (код {code})")

        if last_request and now - last_request > 45:
            if not idle_told:
                idle_told = True
                info(f"45 с нет запросов (всего было {total}). Если это был стенд, прогон, похоже, закончился")
                todo("В боте: /history -> отчёт. Перед следующим прогоном нажми Ctrl+C и запусти скрипт заново")
        else:
            idle_told = False
        if not seen and not warned_silence and now - started > 90:
            warned_silence = True
            warn("За 90 с снаружи не пришло ни одного запроса. Если прогон уже идёт, возможные причины:")
            print(f"    - в боте указан не тот IP (нужен {ip}, узлов {len(nodes.ports)})\n"
                  "    - стенд в другой сети или Wi-Fi не пускает устройства друг к другу\n"
                  f"    Проверка: открой на телефоне в этой же сети http://{ip}:{nodes.ports[0]}/status")

        network = all(source_ip(t) == ip for t in targets)
        if network != network_ok:
            network_ok = network
            if network:
                ok("Сеть снова в порядке")
            else:
                warn("Сеть изменилась: включился VPN или сменился IP. Стенд может потерять ноды")
                todo("Выключи VPN. Если сменился IP, перезапусти скрипт и обнови адрес в «Мой кластер»")

        current = agreed_leader(nodes.statuses(), len(nodes.ports))
        if current and current != leader:
            if leader:
                (info if toxiproxy else warn)(f"Новый лидер {current[0]}, терм {current[1]}"
                                              + (" (в Toxiproxy это нормально)" if toxiproxy else ""))
            leader = current


# ---------- Сценарий ----------

def run(args) -> None:
    ports = [args.base_port + i for i in range(args.nodes)]
    toxiproxy = args.mode == "toxiproxy"
    WORK.mkdir(exist_ok=True)

    own_ips, links = ask_instruction(ports) if toxiproxy else (set(), None)
    addresses = sorted({a for peers in (links or {}).values() for a in peers.values()})

    if args.no_checks:
        ip, targets = args.ip or "127.0.0.1", []
        warn("Проверки сети, VPN и брандмауэра пропущены")
    else:
        address = pick_address(args.ip)
        ip = address["ip"]
        ok(f"Твой IP {ip} (сеть {address['net']})")
        targets = [address["gw"], *sorted({a.rsplit(":", 1)[0] for a in addresses})]
    if own_ips and own_ips != {ip}:
        raise Problem(f"В инструкции бота твой адрес {', '.join(own_ips)}, а сейчас он {ip}.\n"
                      f"В боте: /cluster -> укажи {ip}, затем заново открой «📖 Toxiproxy» и скопируй сообщение.")
    if not args.no_checks:
        wait_vpn_off(ip, targets)
        check_firewall(ports)
    free_ports_for_nodes(ports)

    if toxiproxy:
        wait_proxies(addresses)
    info("Запускаю ноды...")
    # Не даём компьютеру уснуть, пока работает скрипт
    ctypes.windll.kernel32.SetThreadExecutionState(0x80000001)
    nodes = Nodes(ports, ip, links)
    try:
        wait_cluster(nodes, toxiproxy)
        if toxiproxy:
            todo("В боте: /status -> «ОК, Raft запущен» (если кнопки нет, проверка начнётся сама)")
        else:
            todo(f"В боте: /cluster -> IP {ip}, узлов {args.nodes} (если ещё не указано)")
            todo("В боте: /new -> Direct -> smoke. Если пройдёт, запускай набор с CAS и блокировками")
        info("Слежу за прогоном. Это окно не закрывай, остановка нод - Ctrl+C")
        monitor(nodes, ip, targets, toxiproxy)
    finally:
        nodes.stop()
        info("Ноды остановлены")


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        stream.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Запуск Raft для стенда")
    parser.add_argument("mode", nargs="?", choices=["direct", "toxiproxy"])
    parser.add_argument("--ip", help="свой IPv4 в сети стенда (по умолчанию определяется сам)")
    parser.add_argument("--nodes", type=int, default=3)
    parser.add_argument("--base-port", type=int, default=8001)
    parser.add_argument("--no-checks", action="store_true", help="не проверять сеть, VPN и брандмауэр")
    args = parser.parse_args()
    try:
        while args.mode is None:
            args.mode = {"1": "direct", "2": "toxiproxy"}.get(input("Режим: 1 - Direct, 2 - Toxiproxy: ").strip())
        run(args)
    except Problem as e:
        say("[ОШИБКА]", str(e))
        return 1
    except (KeyboardInterrupt, EOFError):
        info("Остановлено")
    return 0


if __name__ == "__main__":
    sys.exit(main())
