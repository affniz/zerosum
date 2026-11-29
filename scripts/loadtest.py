"""Load test for POST /transfers that also proves the ledger is still correct afterwards.

    uv run python scripts/loadtest.py --accounts 1000 --concurrency 64 --duration 30

Creates fresh wallets, funds them, hammers random transfers between them for --duration
seconds, then checks: no 5xx, total money unchanged, no wallet negative, and
/admin/reconciliation reports the cached totals match the entry log.

Each run creates its own tenant (via the admin API) and drives it with that tenant's key.

Load is generated from several processes: a single Python process tops out at a few
hundred req/s and would otherwise be the thing being benchmarked.
"""

import argparse
import asyncio
import os
import random
import statistics
import sys
import time
import uuid
from collections import Counter
from concurrent.futures import ProcessPoolExecutor

import httpx


def _client(base_url: str, token: str, **kwargs) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=base_url, headers={"Authorization": f"Bearer {token}"}, **kwargs
    )


async def _post(client: httpx.AsyncClient, path: str, body: dict) -> dict:
    r = await client.post(path, json=body, headers={"Idempotency-Key": str(uuid.uuid4())})
    r.raise_for_status()
    return r.json()


async def setup(client: httpx.AsyncClient, n: int, initial: int) -> list[str]:
    cash = await _post(
        client, "/accounts", {"name": "cash", "currency": "USD", "normal_balance": "debit"}
    )
    sem = asyncio.Semaphore(32)

    async def one(i: int) -> str:
        async with sem:
            wallet = await _post(
                client,
                "/accounts",
                {"name": f"load-{i}", "currency": "USD", "normal_balance": "credit"},
            )
            await _post(
                client,
                "/transfers",
                {
                    "debit_account_id": cash["id"],
                    "credit_account_id": wallet["id"],
                    "amount": initial,
                    "currency": "USD",
                },
            )
            return wallet["id"]

    return await asyncio.gather(*(one(i) for i in range(n)))


def ms(seconds: float) -> str:
    return f"{seconds * 1000:.1f} ms"


async def _drive(
    base_url: str,
    api_key: str,
    wallets: list[str],
    clients: int,
    start_at: float,
    duration: float,
    max_amount: int,
    seed: int,
) -> tuple[list[float], Counter[str], float, float]:
    latencies: list[float] = []
    outcomes: Counter[str] = Counter()
    limits = httpx.Limits(max_connections=clients, max_keepalive_connections=clients)
    async with _client(base_url, api_key, timeout=30, limits=limits) as client:
        await asyncio.sleep(max(0.0, start_at - time.time()))  # all processes start together
        began = time.time()
        deadline = time.perf_counter() + duration

        async def worker(worker_seed: int) -> None:
            rng = random.Random(worker_seed)
            while time.perf_counter() < deadline:
                src, dst = rng.sample(wallets, 2)
                body = {
                    "debit_account_id": src,
                    "credit_account_id": dst,
                    "amount": rng.randint(1, max_amount),
                    "currency": "USD",
                }
                started = time.perf_counter()
                try:
                    r = await client.post(
                        "/transfers", json=body, headers={"Idempotency-Key": str(uuid.uuid4())}
                    )
                    outcome = str(r.status_code)
                    if r.status_code == 422:
                        outcome += f" {r.json().get('code')}"
                except httpx.HTTPError as exc:
                    outcome = type(exc).__name__
                latencies.append(time.perf_counter() - started)
                outcomes[outcome] += 1

        await asyncio.gather(*(worker(seed * 10_000 + i) for i in range(clients)))
    return latencies, outcomes, began, time.time()


def _drive_process(*args: object) -> tuple[list[float], Counter[str], float, float]:
    return asyncio.run(_drive(*args))  # type: ignore[arg-type]


async def _verify(
    base_url: str, api_key: str, admin_token: str, wallets: list[str]
) -> tuple[list[int], dict]:
    async with _client(base_url, api_key, timeout=60) as client:
        sem = asyncio.Semaphore(32)

        async def balance(wallet: str) -> int:
            async with sem:
                return (await client.get(f"/accounts/{wallet}")).json()["balance"]

        balances = await asyncio.gather(*(balance(w) for w in wallets))
        report = (
            await client.get(
                "/admin/reconciliation", headers={"Authorization": f"Bearer {admin_token}"}
            )
        ).json()
    return list(balances), report


async def _setup(
    base_url: str, admin_token: str, accounts: int, initial: int
) -> tuple[str, list[str]]:
    async with _client(base_url, admin_token, timeout=30) as admin:
        r = await admin.post("/admin/tenants", json={"name": f"loadtest-{uuid.uuid4().hex[:6]}"})
        r.raise_for_status()
        api_key = r.json()["api_key"]["key"]
    async with _client(base_url, api_key, timeout=30) as client:
        return api_key, await setup(client, accounts, initial)


def run(args: argparse.Namespace) -> int:
    print(f"setting up {args.accounts} wallets ...", flush=True)
    api_key, wallets = asyncio.run(
        _setup(args.base_url, args.admin_token, args.accounts, args.initial_balance)
    )

    procs = max(1, min(args.processes, args.concurrency))
    shares = [args.concurrency // procs + (i < args.concurrency % procs) for i in range(procs)]
    print(
        f"running {args.concurrency} concurrent clients across {procs} processes "
        f"for {args.duration}s ...",
        flush=True,
    )
    start_at = time.time() + 2.0
    with ProcessPoolExecutor(max_workers=procs) as pool:
        futures = [
            pool.submit(
                _drive_process,
                args.base_url,
                api_key,
                wallets,
                share,
                start_at,
                args.duration,
                args.max_amount,
                i,
            )
            for i, share in enumerate(shares)
        ]
        results = [f.result() for f in futures]

    latencies = [x for r in results for x in r[0]]
    outcomes: Counter[str] = sum((r[1] for r in results), Counter())
    elapsed = max(r[3] for r in results) - min(r[2] for r in results)
    balances, report = asyncio.run(_verify(args.base_url, api_key, args.admin_token, wallets))

    total = len(latencies)
    q = statistics.quantiles(latencies, n=100, method="inclusive")
    server_errors = sum(n for k, n in outcomes.items() if k[0] not in "24")
    conserved = sum(balances) == args.accounts * args.initial_balance
    non_negative = min(balances) >= 0

    print()
    print("| accounts | concurrency | requests | throughput | p50 | p95 | p99 | max |")
    print("|---:|---:|---:|---:|---:|---:|---:|---:|")
    print(
        f"| {args.accounts:,} | {args.concurrency} | {total:,} | {total / elapsed:,.0f} req/s "
        f"| {ms(q[49])} | {ms(q[94])} | {ms(q[98])} | {ms(max(latencies))} |"
    )
    print()
    for outcome, n in outcomes.most_common():
        print(f"  {outcome:<32} {n:>8,}  ({n / total:.1%})")
    print()
    print(f"  5xx / transport errors         {server_errors}")
    print(f"  money conserved                {conserved}  (sum of wallets = {sum(balances):,})")
    print(f"  no negative wallets            {non_negative}")
    print(
        f"  reconciliation ok              {report['ok']}  "
        f"({report['accounts_checked']:,} accounts, {report['entries_checked']:,} entries)"
    )
    return 0 if (server_errors == 0 and conserved and non_negative and report["ok"]) else 1


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    p.add_argument("--base-url", default="http://localhost:8000")
    p.add_argument(
        "--admin-token",
        default=os.environ.get("ADMIN_TOKEN", "dev-admin-token"),
        help="operator token, used to create the run's tenant (default: $ADMIN_TOKEN)",
    )
    p.add_argument("--accounts", type=int, default=1000)
    p.add_argument("--concurrency", type=int, default=64)
    p.add_argument("--duration", type=float, default=30)
    p.add_argument("--processes", type=int, default=4)
    p.add_argument("--initial-balance", type=int, default=100_000)
    p.add_argument("--max-amount", type=int, default=5_000)
    return run(p.parse_args())


if __name__ == "__main__":
    sys.exit(main())
