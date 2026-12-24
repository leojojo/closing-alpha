from __future__ import annotations

import sys
import types


def _stub_ibapi() -> None:
    """Minimal ibapi stub so the adapter's error handling is testable
    without the official TWS API installed."""
    if "ibapi" in sys.modules:
        return
    ibapi = types.ModuleType("ibapi")
    client_mod = types.ModuleType("ibapi.client")
    contract_mod = types.ModuleType("ibapi.contract")
    wrapper_mod = types.ModuleType("ibapi.wrapper")

    class EClient:
        def __init__(self, wrapper=None):
            self._wrapper = wrapper

    class EWrapper:
        def nextValidId(self, orderId):
            pass

        def connectionClosed(self):
            pass

        def tickPrice(self, reqId, tickType, price, attrib):
            pass

        def tickSize(self, reqId, tickType, size):
            pass

        def tickString(self, reqId, tickType, value):
            pass

        def tickGeneric(self, reqId, tickType, value):
            pass

        def tickReqParams(self, tickerId, minTick, bboExchange, snapshotPermissions):
            pass

        def marketDataType(self, reqId, marketDataType):
            pass

        def contractDetails(self, reqId, contractDetails):
            pass

        def contractDetailsEnd(self, reqId):
            pass

    class Contract:
        def __init__(self):
            self.conId = 0
            self.symbol = ""
            self.secType = ""
            self.exchange = ""
            self.currency = ""

    class ContractDetails:
        def __init__(self):
            self.contract = Contract()
            self.longName = ""

    client_mod.EClient = EClient
    contract_mod.Contract = Contract
    contract_mod.ContractDetails = ContractDetails
    wrapper_mod.EWrapper = EWrapper
    ibapi.client = client_mod
    ibapi.contract = contract_mod
    ibapi.wrapper = wrapper_mod
    sys.modules["ibapi"] = ibapi
    sys.modules["ibapi.client"] = client_mod
    sys.modules["ibapi.contract"] = contract_mod
    sys.modules["ibapi.wrapper"] = wrapper_mod


_stub_ibapi()

from closing_alpha.ibkr_adapter import IBKR_MARKET_DATA_REFUSED_CODE, IBKRBase  # noqa: E402


def test_error_354_sets_market_data_refused() -> None:
    client = IBKRBase()
    assert not client.market_data_refused.is_set()
    client.error(1001, 0, IBKR_MARKET_DATA_REFUSED_CODE, "Market data not subscribed")
    assert client.market_data_refused.is_set()


def test_other_errors_do_not_set_market_data_refused() -> None:
    client = IBKRBase()
    client.error(1001, 0, 200, "No security definition has been found")
    assert not client.market_data_refused.is_set()


def test_error_1101_1102_clears_connection_lost() -> None:
    client = IBKRBase()
    client.connection_lost.set()
    assert client.connection_lost.is_set()
    client.error(0, 0, 1101, "Connectivity restored - data is lost")
    assert not client.connection_lost.is_set()

    client.connection_lost.set()
    assert client.connection_lost.is_set()
    client.error(0, 0, 1102, "Connectivity restored - data maintained")
    assert not client.connection_lost.is_set()
