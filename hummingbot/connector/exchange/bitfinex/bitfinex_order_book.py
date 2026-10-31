"""P0 levels retained at venue precision for CRC32, independently of float-based HB books."""

import zlib
from decimal import Decimal
from itertools import zip_longest


def checksum_number(value):
    value = Decimal(str(value))
    if value == 0:
        return "0"
    if value.adjusted() >= -6:
        text = format(value, "f")
        return text.rstrip("0").rstrip(".") if "." in text else text
    return str(value.normalize()).lower().replace("e-0", "e-")


class BitfinexOrderBook:
    def __init__(self):
        self.bids = {}
        self.asks = {}
        self.initialized = False

    def snapshot(self, rows):
        self.bids.clear()
        self.asks.clear()
        for row in rows:
            self.update(row)
        self.initialized = True

    def update(self, row):
        price, count, amount = Decimal(str(row[0])), int(row[1]), Decimal(str(row[2]))
        if not price.is_finite() or price <= 0 or not amount.is_finite() or amount == 0 or count < 0:
            raise ValueError("Invalid P0 book level")
        side = self.bids if amount > 0 else self.asks
        if count == 0:
            side.pop(price, None)
        else:
            side[price] = amount
        if len(self.bids) > 400 or len(self.asks) > 400:
            raise ValueError("Book exceeded subscribed depth")

    def checksum(self):
        bids = sorted(self.bids, reverse=True)[:25]
        asks = sorted(self.asks)[:25]
        values = []
        for bid, ask in zip_longest(bids, asks):
            if bid is not None:
                values.extend((checksum_number(bid), checksum_number(self.bids[bid])))
            if ask is not None:
                values.extend((checksum_number(ask), checksum_number(self.asks[ask])))
        return zlib.crc32(":".join(values).encode()) & 0xFFFFFFFF

    def levels(self):
        return (
            [[float(p), float(self.bids[p])] for p in sorted(self.bids, reverse=True)],
            [[float(p), float(-self.asks[p])] for p in sorted(self.asks)],
        )
