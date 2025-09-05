### Order received
```json
{
  "id": "XYZ00000001",
  "name": "order.received",
  "timestamp": "2023-03-20T12:34:56Z",
  "body": {
    "orderId": "ABC1234567890"
  }
}
```

### Order confirmed
```json
{
  "id": "XYZ00000002",
  "name": "order.confirmed",
  "timestamp": "2023-03-20T12:34:56Z",
  "body": {
    "orderId": "ABC1234567890"
  }
}
```

### Order ready for shipping
```json
{
  "id": "XYZ00000003",
  "name": "order.ready_for_shipping",
  "timestamp": "2023-03-20T12:34:56Z",
  "body": {
    "orderId": "ABC1234567890",
    "warehouseId": "WHS1234567890"
  }
}
```

### Notification pending
```json
{
  "id": "XYZ00000004",
  "name": "notification.pending",
  "timestamp": "2023-03-20T12:34:56Z",
  "body": {
    "orderId": "ABC1234567890",
    "channel": "email",
    "receiver": "customer@example.com"
  }
}
```

### Error during processing
```json
{
  "id": "XYZ00000005",
  "name": "error.processing_message",
  "timestamp": "2023-03-20T12:34:56Z",
  "body": {
    "messageId": "XYZ00000003"
  }
}
```
