# CreateOrderData

## OpenAPI Specification

```yaml
openapi: 3.0.1
info:
  title: ''
  description: ''
  version: 1.0.0
paths: {}
components:
  schemas:
    SelfTradePreventionStrategy:
      type: string
      description: Self-trade prevention strategy
      enum:
        - CANCEL_MAKER
        - CANCEL_TAKER
        - CANCEL_BOTH
      x-apidog-folder: ''
    OrderStrategy:
      type: string
      description: Order execution strategy.
      enum:
        - MARKET
        - LIMIT
      x-apidog-folder: ''
    CreateOrderData:
      type: object
      title: CreateOrderData
      description: Create order request data
      required:
        - pricePerShare
        - strategy
        - order
      properties:
        pricePerShare:
          type: string
        strategy:
          $ref: '#/components/schemas/OrderStrategy'
        slippageBps:
          type: string
        isFillOrKill:
          type: boolean
        isPostOnly:
          type: boolean
        reservedBalancePolicy:
          type: object
          properties: {}
        isMinAmountOut:
          type: boolean
          description: >-
            Signals that `takerAmount` is deflated and represents a signed
            minimum,

            not the actual fill target. When `true` the backend derives the
            actual

            share quantity from the expected cost:

            `amount = makerAmount * 1e18 / priceInCurrency`.
        selfTradePrevention:
          $ref: '#/components/schemas/SelfTradePreventionStrategy'
        order:
          $ref: '#/components/schemas/ContractOrder'
      x-apidog-orders:
        - pricePerShare
        - strategy
        - slippageBps
        - isFillOrKill
        - isPostOnly
        - reservedBalancePolicy
        - isMinAmountOut
        - selfTradePrevention
        - order
      x-apidog-folder: ''
    ContractOrder:
      type: object
      title: ContractOrder
      description: Contract order data (the signed order)
      required:
        - salt
        - maker
        - signer
        - taker
        - tokenId
        - makerAmount
        - takerAmount
        - expiration
        - nonce
        - feeRateBps
        - side
        - signatureType
      properties:
        hash:
          type: string
          maxLength: 66
        salt:
          type: string
        maker:
          type: string
        signer:
          type: string
        taker:
          type: string
        tokenId:
          type: string
        makerAmount:
          type: string
        takerAmount:
          type: string
        expiration:
          type: integer
          format: int64
          description: Unix timestamp in seconds
        nonce:
          type: string
        feeRateBps:
          type: string
        side:
          type: integer
          format: int32
        signatureType:
          type: integer
          format: int32
        signature:
          type: string
          maxLength: 200
      x-apidog-orders:
        - hash
        - salt
        - maker
        - signer
        - taker
        - tokenId
        - makerAmount
        - takerAmount
        - expiration
        - nonce
        - feeRateBps
        - side
        - signatureType
        - signature
      x-apidog-folder: ''
  securitySchemes: {}
servers:
  - url: https://api-testnet.predict.fun
    description: Testing Env
  - url: https://api.predict.fun
    description: Prod Env
security: []

```
