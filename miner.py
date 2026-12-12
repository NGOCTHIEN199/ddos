import asyncio
import re
import sys
import time
import aiohttp

if sys.platform == "win32":
    asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

SOURCES = [
    "https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=3000&country=all&ssl=all&anonymity=all",
    "https://api.proxyscrape.com/v3/free-proxy-list/get?request=displayproxies&protocol=http&proxy_format=ipport&format=text&timeout=3000",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/http.txt",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks4.txt",
    "https://raw.githubusercontent.com/TheSpeedX/PROXY-List/master/socks5.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies/http.txt",
    "https://raw.githubusercontent.com/monosans/proxy-list/main/proxies_anonymous/http.txt",
    "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/http.txt",
    "https://raw.githubusercontent.com/ShiftyTR/Proxy-List/master/https.txt",
    "https://raw.githubusercontent.com/roosterkid/openproxylist/main/HTTPS_RAW.txt",
    "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS4_RAW.txt",
    "https://raw.githubusercontent.com/roosterkid/openproxylist/main/SOCKS5_RAW.txt",
    "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-http.txt",
    "https://raw.githubusercontent.com/jetkai/proxy-list/main/online-proxies/txt/proxies-https.txt",
    "https://raw.githubusercontent.com/hookzof/socks5_list/master/proxy.txt",
    "https://raw.githubusercontent.com/mmpx12/proxy-list/master/http.txt",
    "https://raw.githubusercontent.com/mmpx12/proxy-list/master/https.txt",
    "https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks4.txt",
    "https://raw.githubusercontent.com/mmpx12/proxy-list/master/socks5.txt",
    "https://raw.githubusercontent.com/prxchk/proxy-list/main/http.txt",
    "https://raw.githubusercontent.com/prxchk/proxy-list/main/all.txt",
    "https://raw.githubusercontent.com/clarketm/proxy-list/master/proxy-list-raw.txt",
    "https://raw.githubusercontent.com/sunny9577/proxy-scraper/master/proxies.txt",
    "https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/http.txt",
    "https://raw.githubusercontent.com/Zaeem20/FREE_PROXIES_LIST/master/https.txt",
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/http/data.txt",
    "https://raw.githubusercontent.com/proxifly/free-proxy-list/main/proxies/https/data.txt",
    "https://raw.githubusercontent.com/fate0/proxylist/master/proxy.list",
    "https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies/http.txt",
    "https://raw.githubusercontent.com/rdavydov/proxy-list/main/proxies_anonymous/http.txt",
]

TEST_URL = "http://httpbin.org/ip"
MAX_MS = 300
CONCURRENCY = 120
OUTPUT_FILE = "proxies.txt"

PROXY_REGEX = re.compile(r"\b(?:[0-9]{1,3}\.){3}[0-9]{1,3}:[0-9]{2,5}\b")

async def fetch_source(session: aiohttp.ClientSession, url: str) -> set[str]:
    try:
        async with session.get(url, timeout=aiohttp.ClientTimeout(total=10)) as resp:
            if resp.status == 200:
                text = await resp.text()
                return set(PROXY_REGEX.findall(text))
    except Exception:
        pass
    return set()

async def scrape_all() -> list[str]:
    connector = aiohttp.TCPConnector(limit=30, ssl=False, force_close=True)
    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [fetch_source(session, url) for url in SOURCES]
        results = await asyncio.gather(*tasks, return_exceptions=True)
        merged: set[str] = set()
        for res in results:
            if isinstance(res, set):
                merged.update(res)
        return list(merged)

async def ping_once(session: aiohttp.ClientSession, proxy: str) -> float | None:
    proxy_url = f"http://{proxy}"
    start = time.perf_counter()
    try:
        async with session.get(
            TEST_URL,
            proxy=proxy_url,
            timeout=aiohttp.ClientTimeout(total=MAX_MS / 1000.0)
        ) as resp:
            if resp.status == 200:
                await resp.read()
                return (time.perf_counter() - start) * 1000
    except Exception:
        pass
    return None

async def verify_stable_proxy(
    sem: asyncio.Semaphore,
    session: aiohttp.ClientSession,
    proxy: str
) -> tuple[str, float] | None:
    async with sem:
        ms1 = await ping_once(session, proxy)
        if ms1 is None or ms1 > MAX_MS:
            return None

        await asyncio.sleep(1.5)

        ms2 = await ping_once(session, proxy)
        if ms2 is None or ms2 > MAX_MS:
            return None

        avg_ms = round((ms1 + ms2) / 2, 2)
        return (proxy, avg_ms)

def overwrite_proxies_file(filepath: str, proxies: list[tuple[str, float]]) -> None:
    with open(filepath, "w", encoding="utf-8") as f:
        for proxy, _ in proxies:
            f.write(f"{proxy}\n")

async def main():
    print(f"[*] Đang đào proxy từ {len(SOURCES)} nguồn...")
    raw_proxies = await scrape_all()
    print(f"[*] Tìm thấy {len(raw_proxies)} proxy thô. Đang kiểm tra độ ổn định...")

    sem = asyncio.Semaphore(CONCURRENCY)
    connector = aiohttp.TCPConnector(
        limit=CONCURRENCY,
        limit_per_host=20,
        ssl=False,
        force_close=True
    )

    async with aiohttp.ClientSession(connector=connector) as session:
        tasks = [verify_stable_proxy(sem, session, p) for p in raw_proxies]
        results = await asyncio.gather(*tasks, return_exceptions=True)

    valid_proxies = [r for r in results if isinstance(r, tuple)]
    valid_proxies.sort(key=lambda x: x[1])

    if valid_proxies:
        overwrite_proxies_file(OUTPUT_FILE, valid_proxies)
        print(f"[+] Đã xóa dữ liệu cũ và ghi {len(valid_proxies)} proxy mới vào {OUTPUT_FILE}")
        print(f"[+] Top 5 nhanh nhất: {valid_proxies[:5]}")
    else:
        print(f"[!] Không đào được proxy ổn định nào. Giữ nguyên {OUTPUT_FILE} cũ.")

if __name__ == "__main__":
    asyncio.run(main())