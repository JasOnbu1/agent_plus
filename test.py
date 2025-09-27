# save as batch_secure_apply.py
import asyncio
import aiohttp
import csv
import json
import random
import time
from pathlib import Path

URL = "https://www.agentplatypus.xyz/api/secure"

# Tune this if needed
CONCURRENCY = 12          # how many run in parallel
TOTAL_RETRIES = 5         # max retries per account
TIMEOUT_SECS = 20         # per request timeout
RETRY_BASE_SLEEP = 1.5    # backoff base seconds

HEADERS = {
    "accept": "*/*",
    "accept-language": "en-US,en;q=0.9,vi;q=0.8",
    "content-type": "application/json",
    "origin": "https://www.agentplatypus.xyz",
    "priority": "u=1, i",
    "referer": "https://www.agentplatypus.xyz/apply",
    "sec-ch-ua": "\"Not)A;Brand\";v=\"8\", \"Chromium\";v=\"138\", \"Google Chrome\";v=\"138\"",
    "sec-ch-ua-mobile": "?0",
    "sec-ch-ua-platform": "\"Windows\"",
    "sec-fetch-dest": "empty",
    "sec-fetch-mode": "cors",
    "sec-fetch-site": "same-origin",
    "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                  "AppleWebKit/537.36 (KHTML, like Gecko) "
                  "Chrome/138.0.0.0 Safari/537.36",
}

def load_lines(path: str) -> list[str]:
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"Missing file: {path}")
    lines = []
    for line in p.read_text(encoding="utf-8").splitlines():
        s = line.strip()
        if not s or s.startswith("#"):
            continue
        lines.append(s)
    return lines

async def post_one(session: aiohttp.ClientSession, sem: asyncio.Semaphore,
                   username: str, wallet: str, password: str) -> dict:
    payload = {"username": username, "wallet": wallet, "password": password}
    attempt = 0
    while True:
        attempt += 1
        await sem.acquire()
        try:
            await asyncio.sleep(random.uniform(0.05, 0.25))
            try:
                async with session.post(
                    URL,
                    headers=HEADERS,
                    json=payload,
                    timeout=aiohttp.ClientTimeout(total=TIMEOUT_SECS),
                ) as resp:
                    status = resp.status
                    text = await resp.text()
                    try:
                        data = json.loads(text)
                    except Exception:
                        data = {"raw": text}

                    if 200 <= status < 300:
                        return {
                            "username": username,
                            "wallet": wallet,
                            "status": status,
                            "ok": True,
                            "response": data,
                        }

                    if status == 429 and attempt <= TOTAL_RETRIES:
                        ra = resp.headers.get("Retry-After")
                        delay = float(ra) if ra and ra.isdigit() else RETRY_BASE_SLEEP * (2 ** (attempt - 1))
                        await asyncio.sleep(delay + random.uniform(0, 0.5))
                        continue

                    if 500 <= status < 600 and attempt <= TOTAL_RETRIES:
                        delay = RETRY_BASE_SLEEP * (2 ** (attempt - 1))
                        await asyncio.sleep(delay + random.uniform(0, 0.5))
                        continue

                    return {
                        "username": username,
                        "wallet": wallet,
                        "status": status,
                        "ok": False,
                        "response": data,
                    }

            except (aiohttp.ClientError, asyncio.TimeoutError) as e:
                if attempt <= TOTAL_RETRIES:
                    delay = RETRY_BASE_SLEEP * (2 ** (attempt - 1))
                    await asyncio.sleep(delay + random.uniform(0, 0.5))
                    continue
                return {
                    "username": username,
                    "wallet": wallet,
                    "status": None,
                    "ok": False,
                    "response": {"error": str(e)},
                }
        finally:
            sem.release()

async def main():
    password = input("🔐 Enter password for all submissions: ")

    usernames = load_lines("username.txt")
    wallets = load_lines("address.txt")

    n = min(len(usernames), len(wallets))
    if n == 0:
        print("No data found. Ensure username.txt and address.txt have content.")
        return
    if len(usernames) != len(wallets):
        print(f"⚠️ Warning: list lengths differ (usernames={len(usernames)}, addresses={len(wallets)}). "
              f"Only first {n} pairs will be processed.")

    sem = asyncio.Semaphore(CONCURRENCY)

    connector = aiohttp.TCPConnector(limit=CONCURRENCY * 2, ssl=False)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [
            post_one(session, sem, usernames[i], wallets[i], password)
            for i in range(n)
        ]
        t0 = time.time()
        results = []
        for coro in asyncio.as_completed(tasks):
            res = await coro
            results.append(res)
            count = len(results)
            ok = sum(1 for r in results if r["ok"])
            print(f"[{count}/{n}] done — OK: {ok}, FAIL: {count - ok}", end="\r")

    out = Path("results.csv")
    with out.open("w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["username", "wallet", "status_code", "ok", "response_json"])
        for r in results:
            writer.writerow([
                r["username"],
                r["wallet"],
                r["status"] if r["status"] is not None else "",
                "TRUE" if r["ok"] else "FALSE",
                json.dumps(r.get("response", {}), ensure_ascii=False),
            ])

    elapsed = time.time() - t0
    ok = sum(1 for r in results if r["ok"])
    print("\n✅ Done.")
    print(f"Processed: {n} | Success: {ok} | Fail: {n - ok} | Time: {elapsed:.1f}s")
    print("Results saved to results.csv")

if __name__ == "__main__":
    asyncio.run(main())
