"""Bounds for provider prices and sizes used in arithmetic and identities.

At most 28 coefficient digits and 18 fractional places fit the decimal context and
bound plain-text identities. Prices are probabilities; sizes and notionals stay below 10^15.
"""

from decimal import Decimal, InvalidOperation


def _decimal(value: object) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
        raise ValueError("invalid provider decimal")
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError) as error:
        raise ValueError("invalid provider decimal") from error


def _check_precision(number: Decimal) -> None:
    if not number.is_finite():
        raise ValueError("invalid provider decimal")
    parts = number.as_tuple()
    if not isinstance(parts.exponent, int) or len(parts.digits) > 28:
        raise ValueError("provider decimal precision out of range")
    if not -18 <= parts.exponent <= 14:
        raise ValueError("provider decimal precision out of range")


def _check_range(number: Decimal, *, price: bool) -> None:
    limit = Decimal(1) if price else Decimal("1e15")
    if number < 0 or number > limit or (not price and number == limit):
        raise ValueError("provider decimal out of range")


def provider_decimal(value: object, *, price: bool) -> Decimal:
    """Parse a bounded provider number or raise ValueError for an invalid value."""
    number = _decimal(value)
    _check_precision(number)
    _check_range(number, price=price)
    return number
