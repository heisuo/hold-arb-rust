"""Offline cash BUY vectors using official SDK amount and signing implementations.
Synthetic public test key only; no account queries or order submission.
"""
import json
from pathlib import Path
from dataclasses import replace
from decimal import Decimal
from eth_account import Account
from eth_account.messages import encode_typed_data, _hash_eip191_message
from predict_sdk import OrderBuilder, OrderBuilderOptions, ChainId, Side, BuildOrderInput
from predict_sdk.types import MarketHelperValueInput, Book
from polymarket._internal.actions.orders.market import _compute_market_order_amounts
from polymarket._internal.actions.orders.types import UnsignedOrder, BYTES32_ZERO
from polymarket._internal.actions.orders.typed_data import build_order_typed_data, build_order_signature, _build_standard_typed_data

signer=Account.from_key('11'*32)
account='0x'+'22'*20
builder=OrderBuilder.make(ChainId.BNB_MAINNET,signer,OrderBuilderOptions(log_level='ERROR'))
builder._predict_account=account
out=[]
amounts=builder.get_market_order_amounts(MarketHelperValueInput(side=Side.BUY,value_wei=2*10**18,
    slippage_bps=5959,is_min_amount_out=True),Book(market_id=1,asks=[[0.4,100]],bids=[[0.39,100]],update_timestamp_ms=1700000000000))
for neg in (False,True):
 for yielding in (False,True):
  o=builder.build_order('MARKET',BuildOrderInput(side=Side.BUY,token_id='123456789',maker_amount=str(amounts.maker_amount),
    taker_amount=str(amounts.taker_amount),fee_rate_bps=200,nonce=7,salt=123456))
  o=replace(o,expiration='1700000300')
  td=builder.build_typed_data(o,is_neg_risk=neg,is_yield_bearing=yielding)
  out.append(dict(venue='predict',neg=neg,yielding=yielding,sell=False,hash=builder.build_typed_data_hash(td),
    signature=builder.sign_typed_data_order(td).signature,maker=str(amounts.maker_amount),taker=str(amounts.taker_amount)))
maker,taker=_compute_market_order_amounts(amount=Decimal('2'),price=Decimal('.99'),side='BUY',tick_size=Decimal('.01'))
for neg in (False,True):
 exchange='0xe2222d279d744050d28e00520010520000310F59' if neg else '0xE111180000d2663C0091e4f400237545B87B996B'
 o=UnsignedOrder(chain_id=137,builder=BYTES32_ZERO,exchange_address=exchange,expiration=0,maker=account,maker_amount=maker,
    metadata=BYTES32_ZERO,order_type='FOK',salt=123456,side='BUY',signature_type=3,signer=account,taker_amount=taker,
    timestamp=1700000000000,token_id='123456789')
 td=build_order_typed_data(o)
 inner='0x'+signer.sign_message(encode_typed_data(full_message=td)).signature.hex()
 out.append(dict(venue='poly',neg=neg,yielding=False,sell=False,
    hash='0x'+_hash_eip191_message(encode_typed_data(full_message=_build_standard_typed_data(o,protocol_version='2'))).hex(),
    signature=build_order_signature(o,inner),maker=str(maker),taker=str(taker)))
Path(__file__).with_name('cash-signing.json').write_text(json.dumps(out,indent=2))
print('Generated',len(out),'offline official SDK cash BUY vectors')
