#!/usr/bin/env python3
"""Запуск одного или всех узлов с окнами Terminal для их логов."""
import argparse
import pathlib
import shlex
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parents[1]
NODE_PORTS = {"node1": 18001, "node2": 18002, "node3": 18003}


def commands(root, project, nodes):
    compose = ["docker", "compose", "-p", project, "-f", str(root / "compose.yaml")]
    windows = []
    for node in nodes:
        shell = f"cd {shlex.quote(str(root))} && " + shlex.join(
            compose + ["logs", "--follow", "--tail", "80", node]
        )
        windows.append(shell)
    return compose, windows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("node", nargs="?", choices=NODE_PORTS,
                        help="узел для запуска (по умолчанию — все три)")
    parser.add_argument("--directory", type=pathlib.Path, default=ROOT,
                        help="папка проекта (по умолчанию — папка этого скрипта)")
    parser.add_argument("--project", default="raftgo-scenarios", help="имя проекта Docker Compose")
    parser.add_argument("--dry-run", action="store_true", help="показать команды без запуска")
    args = parser.parse_args()
    root = args.directory.resolve()
    compose_file = root / "compose.yaml"
    if not compose_file.is_file():
        parser.error(f"Файл не найден: {compose_file}")
    nodes = (args.node,) if args.node else tuple(NODE_PORTS)
    compose, windows = commands(root, args.project, nodes)
    start = compose + ["up", "-d", "--build", "--no-recreate"]
    if args.dry_run:
        print(shlex.join(start + list(nodes)))
        for shell in windows:
            print(shell)
        return
    if sys.platform != "darwin":
        parser.error("Для открытия окон нужен macOS Terminal. Команды можно посмотреть через --dry-run.")
    result = subprocess.run(
        compose + ["ps", "--status", "running", "--services"],
        check=True, text=True, capture_output=True,
    )
    running = set(result.stdout.splitlines())
    pending = [node for node in nodes if node not in running]
    if pending:
        subprocess.run(start + pending, check=True)
    else:
        print("Выбранные узлы уже работают. Открываю логи.")

    terminal_script = '''on run argv
    tell application "Terminal"
        activate
        repeat with shellCommand in argv
            do script (contents of shellCommand)
        end repeat
    end tell
end run'''
    subprocess.run(["osascript", "-e", terminal_script, *windows], check=True)
    for node in nodes:
        print(f"Swagger {node}: http://localhost:{NODE_PORTS[node]}/swagger/")
    print("Закрытие окна останавливает только просмотр логов, узел продолжает работать.")
    print("Остановить весь стенд и удалить данные из RAM: " +
          shlex.join(compose + ["down", "--remove-orphans"]))


if __name__ == "__main__":
    try:
        main()
    except (subprocess.CalledProcessError, OSError) as error:
        sys.exit(f"Не удалось запустить демонстрацию: {error}")
