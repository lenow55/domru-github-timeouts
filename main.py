#!/usr/bin/env python3
"""
async_github_check.py

Простой скрипт: запускает N асинхронных подключений к GitHub и логирует таймауты/ошибки.
Требует: aiohttp
    pip install aiohttp
"""

import asyncio
import argparse
import logging
from datetime import datetime

import aiohttp


logger = logging.getLogger("gh_check")


async def check_once(session: aiohttp.ClientSession, url: str, idx: int, timeout_sec: float):
    """Одна попытка GET-запроса с таймаутом."""
    start = datetime.utcnow()
    try:
        # aiohttp.ClientTimeout применён к сессии ниже, но можно переопределить здесь
        async with session.get(url) as resp:
            # прочитать тело не обязательно, но можно вызвать .text() / .read()
            await resp.text()
            elapsed = (datetime.utcnow() - start).total_seconds()
            logger.info("OK #%d status=%s elapsed=%.3fs", idx, resp.status, elapsed)
            return True
    except asyncio.TimeoutError:
        logger.error("TIMEOUT #%d after %.1fs", idx, timeout_sec)
        return False
    except aiohttp.ClientError as e:
        logger.error("CLIENT ERROR #%d: %s", idx, e)
        return False
    except Exception as e:
        logger.exception("UNEXPECTED ERROR #%d: %s", idx, e)
        return False


async def run_checks(concurrency: int, url: str, timeout_sec: float):
    """
    Запускает concurrency задач параллельно (всего concurrency запросов).
    Если нужно сделать больше попыток, можно запустить run_checks в цикле или изменить логику.
    """
    timeout = aiohttp.ClientTimeout(total=timeout_sec)
    connector = aiohttp.TCPConnector(limit=0)  # limit=0 -> без лимита на соединения в connector
    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        tasks = [
            asyncio.create_task(check_once(session, url, i + 1, timeout_sec))
            for i in range(concurrency)
        ]
        results = await asyncio.gather(*tasks)
    return results


def setup_logging(logfile: str | None, level=logging.INFO):
    fmt = "%(asctime)s %(levelname)-7s %(name)s: %(message)s"
    handlers = [logging.StreamHandler()]
    if logfile:
        handlers.append(logging.FileHandler(logfile, encoding="utf-8"))
    logging.basicConfig(level=level, format=fmt, handlers=handlers)


def parse_args():
    p = argparse.ArgumentParser(description="Асинхронная проверка подключений к GitHub")
    p.add_argument("-n", "--concurrency", type=int, default=10, help="Сколько одновременных подключений запустить")
    p.add_argument("-t", "--timeout", type=float, default=5.0, help="Таймаут в секундах для каждого запроса")
    p.add_argument("--url", type=str, default="https://api.github.com", help="URL для проверки")
    p.add_argument("--log", type=str, default="gh_check.log", help="Файл логов (по умолчанию gh_check.log)")
    return p.parse_args()


def main():
    args = parse_args()
    setup_logging(args.log)
    logger.info("Запуск: concurrency=%d url=%s timeout=%.1fs", args.concurrency, args.url, args.timeout)

    try:
        results = asyncio.run(run_checks(args.concurrency, args.url, args.timeout))
    except KeyboardInterrupt:
        logger.warning("Прерван пользователем")
        return

    succeeded = sum(1 for r in results if r)
    failed = len(results) - succeeded
    logger.info("Готово: succeeded=%d failed=%d total=%d", succeeded, failed, len(results))


if __name__ == "__main__":
    main()
