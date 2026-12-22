# Minimal standalone sample: checks that the raw IBKR API connection and a
# single market-data subscription work. This is NOT the recorder entry
# point -- the recorder is `closing-alpha record` (src/closing_alpha/).
from ibapi.client import EClient
from ibapi.wrapper import EWrapper
from ibapi.contract import Contract
from ibapi.ticktype import TickTypeEnum

import argparse
import threading 
import time

parser = argparse.ArgumentParser()
parser.add_argument("--snapshot", action="store_true", help="one-time snapshot instead of streaming data")
parser.add_argument("--port", type=int, default=4001, help="IB API socket port (4001 live Gateway, 7496 live TWS)")
parser.add_argument("--host", default="127.0.0.1", help="IB API host (default 127.0.0.1)")
args = parser.parse_args()

MARKET_DATA_REQUEST_ID = 1001

class App(EWrapper, EClient):
    def __init__(self, snapshot=False):
        EClient.__init__(self, self)
        self.snapshot = snapshot

    def nextValidId(self, orderId):
        print("Connected")
        print("Next order ID:", orderId)
        self.reqCurrentTime()

        print("isConnected", self.isConnected())

        contract = Contract()
        contract.symbol   = "9434"
        contract.secType  = "STK"
        contract.exchange = "TSEJ"
        contract.currency = "JPY"

        print("Requesting market data:", MARKET_DATA_REQUEST_ID)
        self.reqMarketDataType(1)
        self.reqMktData(MARKET_DATA_REQUEST_ID, contract, "", self.snapshot, False, [])

    def currentTime(self, server_time):
        print("IBKR server time:", server_time)

    def tickPrice(self, reqId, tickType, price, attrib):
        print("tickPrice", reqId, tickType, price)

    def tickSize(self, reqId, tickType, size):
        print("tickSize", reqId, tickType, size)

    def tickSnapshotEnd(self, reqId):
        print("Snapshot complete:", reqId)

    # IBKR uses error() for errors, warnings, info
    def error(self, reqId, errorTime, errorCode, errorString, advancedOrderRejectJson=""):
        print("IBKR message:", reqId, errorCode, errorString)

app = App(snapshot=args.snapshot)
app.connect(args.host, args.port, clientId=99)

thread = threading.Thread(target=app.run, daemon=True)
thread.start()

try:
    while app.isConnected():
        time.sleep(1)
except KeyboardInterrupt:
    pass

if app.isConnected():
    print("Cancelling:", MARKET_DATA_REQUEST_ID)
    app.cancelMktData(MARKET_DATA_REQUEST_ID)

app.disconnect()
thread.join(timeout=2)
