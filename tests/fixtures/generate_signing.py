"""Offline development fixture generator using official Python SDKs; not a runtime dependency.
This uses an intentionally public, unfunded test key. Never load real credentials here.
"""
import json
from pathlib import Path
from dataclasses import replace
from eth_account import Account
from eth_account.messages import encode_typed_data, _hash_eip191_message
from predict_sdk import OrderBuilder, OrderBuilderOptions, ChainId, Side, BuildOrderInput
from polymarket._internal.actions.orders.types import UnsignedOrder, BYTES32_ZERO
from polymarket._internal.actions.orders.typed_data import build_order_typed_data, build_order_signature, _build_standard_typed_data

key='11'*32
signer=Account.from_key(key)
account='0x'+'22'*20
salt=123456
timestamp=1700000000000
builder=OrderBuilder.make(ChainId.BNB_MAINNET,signer,OrderBuilderOptions(log_level='ERROR'))
# Assign the synthetic wallet only after construction: no on-chain owner lookup in fixtures.
builder._predict_account=account
out=[]
for neg in (False,True):
 for yielding in (False,True):
  for sell in (False,True):
   o=builder.build_order('MARKET',BuildOrderInput(side=Side.SELL if sell else Side.BUY,token_id='123456789',maker_amount=str(5*10**18 if sell else 2*10**18),taker_amount=str(2*10**18 if sell else 5*10**18),fee_rate_bps=200,nonce=7,salt=salt))
   o=replace(o,expiration=str(timestamp//1000+300))
   td=builder.build_typed_data(o,is_neg_risk=neg,is_yield_bearing=yielding)
   h=builder.build_typed_data_hash(td)
   sig=builder.sign_typed_data_order(td).signature
   out.append(dict(venue='predict',neg=neg,yielding=yielding,sell=sell,hash=h,signature=sig))
for neg in (False,True):
 for sell in (False,True):
  exchange='0xe2222d279d744050d28e00520010520000310F59' if neg else '0xE111180000d2663C0091e4f400237545B87B996B'
  o=UnsignedOrder(chain_id=137,builder=BYTES32_ZERO,exchange_address=exchange,expiration=0,maker=account,maker_amount=5_000_000 if sell else 2_000_000,metadata=BYTES32_ZERO,order_type='FOK',salt=salt,side='SELL' if sell else 'BUY',signature_type=3,signer=account,taker_amount=2_000_000 if sell else 5_000_000,timestamp=timestamp,token_id='123456789')
  td=build_order_typed_data(o)
  inner='0x'+signer.sign_message(encode_typed_data(full_message=td)).signature.hex()
  sig=build_order_signature(o,inner)
  h='0x'+_hash_eip191_message(encode_typed_data(full_message=_build_standard_typed_data(o,protocol_version='2'))).hex()
  out.append(dict(venue='poly',neg=neg,yielding=False,sell=sell,hash=h,signature=sig))
Path(__file__).with_name('signing.json').write_text(json.dumps(out,indent=2))
print(f'Wrote {len(out)} offline signing vectors; no network or credentials used.')
