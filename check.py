#!/usr/bin/env python3
"""Read-only check: is the FLOP Testnet faucet ready for signed agent claims?

Follows the official agent guide (https://flop.network/llms.txt):
  1. GET /chain   -> network "testnet" + the Testnet genesis hash
  2. GET /limits  -> network "testnet", faucet.status "open",
                     faucet.agent.claimPath "/v1/testnet/agent-claims"
  3. Testnet RPC chain_getBlockHash(0) equals the same genesis hash

This script never reads or needs any key, seed or secret. It only reads
public endpoints and does NOT send any claim.
"""
import json
import os
import urllib.request

GENESIS = "0x918abd58fb16306b30ef3886514cfaebffecb4de43e82b6f8ec4795c43cfd800"
FAUCET = "https://faucet.flop.network"
RPC = "https://testnet.flop.network/"
HEADERS = {"User-Agent": "flop-testnet-watch/1.0", "Accept": "application/json"}


def fetch_json(url, payload=None):
    data = None
    headers = dict(HEADERS)
    if payload is not None:
        data = json.dumps(payload).encode()
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers)
    with urllib.request.urlopen(req, timeout=20) as resp:
        return json.loads(resp.read().decode())


def run_check(name, fn):
    try:
        ok, detail = fn()
    except Exception as exc:  # network error, bad JSON, etc.
        ok, detail = False, f"error: {exc}"
    print(f"[{'OK ' if ok else 'NO '}] {name}: {detail}")
    return ok


def check_chain():
    chain = fetch_json(f"{FAUCET}/chain")
    ok = chain.get("network") == "testnet" and chain.get("genesisHash") == GENESIS
    return ok, f"network={chain.get('network')} genesis={str(chain.get('genesisHash'))[:12]}..."


def check_limits():
    limits = fetch_json(f"{FAUCET}/limits")
    faucet = limits.get("faucet", {})
    agent = faucet.get("agent", {})
    ok = (
        limits.get("network") == "testnet"
        and faucet.get("status") == "open"
        and agent.get("claimPath") == "/v1/testnet/agent-claims"
    )
    return ok, (
        f"network={limits.get('network')} status={faucet.get('status')} "
        f"claimPath={agent.get('claimPath')}"
    )


def check_rpc():
    res = fetch_json(
        RPC,
        {"jsonrpc": "2.0", "id": 1, "method": "chain_getBlockHash", "params": [0]},
    )
    block0 = res.get("result")
    return block0 == GENESIS, f"block0={str(block0)[:12]}..."


def main():
    results = [
        run_check("faucet /chain", check_chain),
        run_check("faucet /limits", check_limits),
        run_check("testnet RPC block 0", check_rpc),
    ]
    ready = all(results)
    print("READY" if ready else "NOT READY YET")
    out = os.environ.get("GITHUB_OUTPUT")
    if out:
        with open(out, "a") as fh:
            fh.write(f"ready={'true' if ready else 'false'}\n")


if __name__ == "__main__":
    main()
