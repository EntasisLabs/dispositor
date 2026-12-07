# Translate a storefront order with Grapheme

[Back to the examples guide](../README.md)

One [storefront order](order.json) goes to two systems with different schemas. Both transformations are written in Grapheme (`.gr`); the Grapheme CLI handles compilation. The code below is the source you edit, not generated output.

Both queries read the original order from `$input.payload`. The object passed to `projection.emit` is the new payload. Its keys are the field names the destination expects. Any field you leave out, such as `storefront_note`, isn’t sent.

## Billing

Turn the order and customer IDs into billing references. Keep the amount in integer minor units: `2499` cents stays `2499`, with `USD` alongside it.

Source: [`billing.gr`](billing.gr)

```grapheme
import projection from "example/projection"

// Rename and select billing fields. Keep money as integer minor units.
query ToBilling($input: Any) {
  projection.emit(value: {
    invoice_ref: $input.payload.order_id,
    customer_ref: $input.payload.customer_id,
    amount: { minor_units: $input.payload.total_cents, currency: $input.payload.currency }
  })
}
```

Expected output: [`billing.expected.json`](billing.expected.json)

```json
{
  "invoice_ref": "ORD-1042",
  "customer_ref": "C-37",
  "amount": {"minor_units": 2499, "currency": "USD"}
}
```

## Warehouse

Keep the order reference, shipping region and item list. Omit billing data and keep the postal code as a string so `02139` retains its leading zero.

Source: [`warehouse.gr`](warehouse.gr)

```grapheme
import projection from "example/projection"

// The warehouse needs item and routing data, not the billing amount.
query ToWarehouse($input: Any) {
  projection.emit(value: {
    fulfillment_ref: $input.payload.order_id,
    ship_to: { postal_code: $input.payload.shipping.postal_code, country: $input.payload.shipping.country },
    items: $input.payload.items
  })
}
```

Expected output: [`warehouse.expected.json`](warehouse.expected.json)

```json
{
  "fulfillment_ref": "ORD-1042",
  "ship_to": {"postal_code": "02139", "country": "US"},
  "items": [{"sku": "MUG-BLUE", "quantity": 2}]
}
```

To check what Dispositor actually sends over HTTP, see the [optional delivery smoke test](SMOKE.md).
