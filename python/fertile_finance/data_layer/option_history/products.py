"""Native option feed identities shared by the publisher and local reader."""

# Dataset, native feed, writer job and requested output frequencies. Historical
# pairings use strict-before-trade quotes, never ordered/live or inclusive ticks.
PRODUCTS = {
    "option_ohlc": ("ohlc", "ohlc", ("1m", "1d")),
    "option_chain": ("chain", "chain", ("1d",)),
    "option_oi": ("open_interest", "oi", ("1d",)),
    "option_greeks": ("greeks_eod", "eod", ("1d",)),
    "option_greeks_second_order": ("greeks_second_order", "minute", ("1m",)),
    "option_trade_quote": ("trade_quote", "strict", ("event",)),
}
