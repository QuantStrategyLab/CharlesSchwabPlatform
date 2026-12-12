"""Opt-in, read-only cash-flow snapshot for reports."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import logging
import re
from typing import Any


_IN = frozenset({"ACH_RECEIPT", "CASH_RECEIPT", "WIRE_IN"})
_OUT = frozenset({"ACH_DISBURSEMENT", "CASH_DISBURSEMENT", "WIRE_OUT"})
_SIGNED = frozenset({"ELECTRONIC_FUND", "JOURNAL"})
_CASH = _IN | _OUT | _SIGNED
_INTERNAL = frozenset({"TRADE", "DIVIDEND_OR_INTEREST", "MONEY_MARKET"})
_MONEY = re.compile(r"^-?(?:0|[1-9]\d{0,11})(?:\.\d{1,8})?$")
_SETTLEMENT_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}[Tt]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:[Zz]|[+-]\d{2}:[0-5]\d)"
)


def external_flow_enabled(config: Mapping[str, str]) -> bool:
    return config.get("SCHWAB_EXTERNAL_FLOW_EXPORT_ENABLED") == "true"


def _instant(value: Any) -> datetime:
    if not isinstance(value, str):
        raise ValueError("external_flow_time_invalid")
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("external_flow_time_invalid") from None
    if parsed.tzinfo is None:
        raise ValueError("external_flow_timezone_required")
    return parsed.astimezone(timezone.utc)


def _utc(value: datetime) -> str:
    return value.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _loses_fractional_precision(value: str, digits: int) -> bool:
    return any(char != "0" for fraction in re.findall(r"[.,](\d+)", value) for char in fraction[digits:])


def _cash_direction(kind: str, value: Decimal, description: Any) -> str | None:
    if kind in _SIGNED:
        label = " ".join(str(description or "").upper().split())
        if re.search(r"\b(?:INTERNAL|SWEEP|MARGIN|FEES?|REVERSAL|CORRECTION|ADJUSTMENT)\b", label):
            return None
        if kind == "JOURNAL":
            # A cash leg alone does not prove a movement across the account boundary.
            inbound = re.search(r"\b(?:DEPOSIT|(?:ACH|WIRE) (?:IN|CREDIT)|TRANSFER (?:FROM|IN)|JOURNAL FROM ACCOUNT)\b", label)
            outbound = re.search(r"\b(?:WITHDRAWAL|(?:ACH|WIRE) (?:OUT|DEBIT)|TRANSFER (?:TO|OUT)|JOURNAL TO ACCOUNT)\b", label)
            if bool(inbound) != (value > 0) or bool(outbound) != (value < 0):
                return None
            return "transfer_in" if value > 0 else "transfer_out"
    if (kind in _IN and value < 0) or (kind in _OUT and value > 0):
        return None
    return "deposit" if value > 0 else "withdrawal"


def _daily_flow(start: datetime, end: datetime, records: list[dict[str, Any]]) -> dict[str, Any]:
    # The receiver accepts (start, end] at millisecond precision. Keep midnight
    # in its own UTC day and close the newest window at the actual observation.
    tick = timedelta(milliseconds=1)
    days = {(start.date() + timedelta(days=i)).isoformat(): []
            for i in range((end.date() - start.date()).days + 1)}
    for record in records:
        days[record["effective_at"][:10]].append(record)
    windows = []
    cursor = start - tick
    for day, rows in days.items():
        stop = min(end, _instant(day + "T00:00:00Z") + timedelta(days=1) - tick)
        windows.append({
            "currency": "USD", "date": day, "period_start": _utc(cursor), "period_end": _utc(stop),
            "source": "schwab_transactions", "coverage": "incomplete", "records": rows,
        })
        cursor = stop
    flow = {"schema_version": "external_flow.v2", "windows": windows}
    count = len(records)
    while count > 256 or len(json.dumps(flow, separators=(",", ":")).encode()) > 32768:
        if len(windows) == 1:
            raise ValueError("external_flow_day_too_large")
        count -= len(windows.pop(0)["records"])
    if len(windows) < len(days):
        logging.getLogger(__name__).warning(
            "external_flow_lookback_trimmed omitted_days=%d omitted_records=%d",
            len(days) - len(windows), len(records) - count,
        )
    return flow


def project_external_flow_snapshot(
    transactions: Sequence[Mapping[str, Any]] | None,
    *,
    expected_account_hash: str,
    observed_account_hash: str,
    period_start: str,
    period_end: str,
    currency: str | None,
    source_complete: bool = False,
    enabled: bool = False,
    daily: bool = False,
) -> dict[str, Any] | None:
    """Project exact (start, end] or daily [start, end] transactions.

    Currency must be owner-confirmed exactly as in the existing USD account-facts
    contract. Unknown journals, non-cash transfers, reversals, missing timestamps,
    duplicate conflicts or unverified pagination prevent complete coverage.
    """
    if enabled is not True:
        return None
    if not expected_account_hash or observed_account_hash != expected_account_hash:
        raise ValueError("external_flow_account_mismatch")
    start, end = _instant(period_start), _instant(period_end)
    if end <= start or end - start > timedelta(days=30 if daily else 2) or currency != "USD":
        raise ValueError("external_flow_window_or_currency_invalid")
    complete = source_complete is True and isinstance(transactions, (list, tuple))
    records: dict[str, dict[str, Any]] = {}
    for tx in transactions or []:
        if not isinstance(tx, Mapping):
            complete = False
            continue
        kind = tx.get("type")
        if kind in _INTERNAL:
            continue
        if kind not in _CASH:
            complete = False
            continue
        try:
            when = _instant(tx.get("time"))
        except ValueError:
            complete = False
            continue
        if when > end or when < start or (when == start and not daily):
            continue
        items = tx.get("transferItems")
        if (tx.get("status") != "VALID" or not isinstance(items, list) or not items
                or any(tx.get(field) not in (None, 0, "0", []) for field in ("fees", "commission", "transactionFee"))
                or any(not isinstance(i, Mapping) or not isinstance(i.get("instrument"), Mapping)
                       or i["instrument"].get("assetType") != "CURRENCY" or i.get("feeType") is not None for i in items)):
            complete = False
            continue
        native_id = tx.get("activityId")
        amount = tx.get("netAmount")
        try:
            if isinstance(amount, bool) or amount is None:
                raise ValueError
            value = Decimal(str(amount))
            text = format(value, "f")
            if (not value.is_finite() or not _MONEY.fullmatch(text) or value == 0
                    or isinstance(native_id, bool)
                    or not isinstance(native_id, (str, int)) or not str(native_id)):
                raise ValueError
        except (ValueError, InvalidOperation):
            complete = False
            continue
        if kind in _SIGNED:
            # Recognizing a signed transfer does not upgrade legacy instant coverage.
            complete = False
        direction = _cash_direction(kind, value, tx.get("description"))
        if direction is None:
            complete = False
            continue
        settlement = tx.get("settlementDate")
        if settlement is not None:
            try:
                # Keep the broker calendar date as metadata, never as flow time.
                if isinstance(settlement, str) and _SETTLEMENT_TIMESTAMP.fullmatch(settlement):
                    settlement = datetime.fromisoformat(settlement.upper().replace("Z", "+00:00")).date().isoformat()
                elif date.fromisoformat(settlement).isoformat() != settlement:
                    raise ValueError
            except (ValueError, TypeError):
                complete = False
                continue
        ref = hashlib.sha256(f"schwab_transactions\0{expected_account_hash}\0{native_id}".encode()).hexdigest()
        record = {"source_ref": ref, "type": direction,
                  "amount": text, "effective_at": _utc(when), "settlement_date": settlement, "transfer_ref": None}
        if ref in records and records[ref] != record:
            raise ValueError("external_flow_conflict")
        records[ref] = record
    if not daily and len(records) > 256:
        raise ValueError("external_flow_size_limit")
    ordered = sorted(records.values(), key=lambda r: r["source_ref"])
    if daily:
        return _daily_flow(start, end, ordered)
    return {"schema_version": "external_flow.v1", "windows": [{
        "currency": currency, "date": end.date().isoformat(), "period_start": _utc(start), "period_end": _utc(end),
        "source": "schwab_transactions", "coverage": "complete" if complete else "incomplete",
        "records": ordered,
    }]}


def attach_external_flow_snapshot(
    history: Mapping[str, Any], snapshot: Mapping[str, Any] | None, *, enabled: bool = False,
) -> dict[str, Any]:
    """Add an optional already-observed source to the existing trusted upload."""
    result = dict(history)
    if enabled is not True or snapshot is None:
        return result
    end = _instant(snapshot.get("period_end"))
    if end > _instant(history.get("observed_finished_at")):
        raise ValueError("external_flow_observation_mismatch")
    result["externalFlow"] = project_external_flow_snapshot(
        snapshot.get("transactions"), expected_account_hash=history.get("account_hash"),
        observed_account_hash=snapshot.get("account_hash"), period_start=snapshot.get("period_start"),
        period_end=snapshot.get("period_end"), currency=snapshot.get("currency"),
        source_complete=snapshot.get("source_complete") is True, enabled=True,
        daily=snapshot.get("daily") is True,
    )
    return result


def collect_external_flow_snapshot(
    client: Any, *, account_hash: str, period_start: str, period_end: str,
    currency: str | None, enabled: bool = False, source_complete: bool = False, daily: bool = False,
) -> dict[str, Any] | None:
    """Optional snapshot seam for an already-authenticated, account-bound reader.

    This does not construct clients or access credentials. Completeness must be
    established by the caller's approved source/backfill policy; HTTP 200 alone
    cannot prove it. The report publisher projects this raw envelope once.
    The SDK sends whole seconds, so query outwards and retain the exact local
    interval. The caller must still qualify the vendor query clock and coverage.
    """
    if enabled is not True:
        return None
    start, end = _instant(period_start), _instant(period_end)
    if not account_hash or end <= start or end - start > timedelta(days=30 if daily else 2):
        raise ValueError("external_flow_window_or_account_invalid")
    if currency != "USD":
        raise ValueError("external_flow_window_or_currency_invalid")
    if any(_loses_fractional_precision(value, 6) for value in (period_start, period_end)):
        raise ValueError("external_flow_time_precision_invalid")
    query_start = start.replace(microsecond=0)
    try:
        # Strictly above end, including a whole-second end with exclusive bounds.
        query_end = end.replace(microsecond=0) + timedelta(seconds=1)
    except OverflowError:
        raise ValueError("external_flow_window_or_account_invalid") from None
    filters = {}
    if daily:
        # Include midnight even for an exclusive SDK lower bound. Exclude trades
        # at the broker so an active account does not exhaust the response cap.
        from schwab.client import Client
        query_start -= timedelta(seconds=1)
        filters["transaction_types"] = [Client.Transactions.TransactionType(name) for name in sorted(_CASH)]
    response = client.get_transactions(account_hash, start_date=query_start, end_date=query_end, **filters)
    if response.status_code != 200:
        raise ValueError("external_flow_source_unavailable")
    transactions = response.json()
    if not isinstance(transactions, list):
        raise ValueError("external_flow_source_invalid")
    if daily:
        if len(transactions) >= 3000:
            raise ValueError("external_flow_source_truncated")
        return {
            "account_hash": account_hash, "period_start": _utc(start), "period_end": _utc(end),
            "currency": currency, "daily": True, "source_complete": False,
            "transactions": [tx for tx in transactions if isinstance(tx, Mapping) and tx.get("type") in _CASH],
        }
    # The documented cap is checked before filtering. Millisecond serialization
    # cannot certify sub-ms boundaries or external events as lossless either.
    complete = (source_complete is True and len(transactions) < 3000
                and not any(_loses_fractional_precision(value, 3) for value in (period_start, period_end)))
    selected = []
    for tx in transactions:
        if not isinstance(tx, Mapping) or tx.get("type") not in _IN | _OUT | _INTERNAL:
            selected.append(tx)  # Unknown facts must reach the conservative projector.
            continue
        try:
            when = _instant(tx.get("time"))
        except ValueError:
            selected.append(tx)
            continue
        if _loses_fractional_precision(tx["time"], 6):
            selected.append(tx)  # datetime cannot determine membership without truncation.
            complete = False
            continue
        if start < when <= end:
            selected.append(tx)
            if tx.get("type") in _CASH and _loses_fractional_precision(tx["time"], 3):
                complete = False
    return {
        "account_hash": account_hash, "period_start": _utc(start), "period_end": _utc(end),
        "currency": currency, "source_complete": complete, "transactions": selected,
    }
