# payment-idempotency

[![tests](https://github.com/finchain-solutions/payment-idempotency/actions/workflows/tests.yml/badge.svg)](https://github.com/finchain-solutions/payment-idempotency/actions/workflows/tests.yml)
![python](https://img.shields.io/badge/python-3.10%E2%80%933.13-blue)
![license](https://img.shields.io/badge/license-MIT-green)

A small, dependency-free implementation of idempotency keys for payment APIs, using SQLite.

A customer taps **Pay**, the network drops, the app retries. Without idempotency the card is charged twice.

```python
from idempotency import IdempotencyStore, SafeToRetry

store = IdempotencyStore("keys.db")

response = store.run(
    scope=merchant_id,
    key=request.headers["Idempotency-Key"],
    request=request.json,
    operation=lambda: provider.charge(request.json),
)
```

| Situation | What happens |
|---|---|
| Same key, same body | The stored response is returned |
| Same key, different body | `KeyReusedError` |
| First request still running | `InProgressError` |
| `operation` raises `SafeToRetry` | Key is released |
| Timeout or crash (outcome unknown) | Key stays locked until you `resolve()` or `release()` it |

The last row matters most: after a timeout you do not know whether money moved, so running the operation again is the wrong default. Check with the provider, then resolve the key. Both calls raise `NotPendingError` if the key is unknown or already finished, so a typo is noticed and a stored response is never overwritten.

## Tests

```
python -m unittest -v
```

Python 3.10+. Threads can share one store, and several processes can open the same file. SQLite serialises writers, which suits one application server. For several servers, move the table to PostgreSQL and keep the same state machine.

## Background

[Idempotency in payment APIs: the bug that charges customers twice](https://finchain-solutions.com/en/insights/payment-idempotency/)

Built by [FinChain Solutions](https://finchain-solutions.com/en/). MIT licence. This is example code: review it against your own requirements before you use it with real money.
