
Then, in a second terminal, in this folder, `uv run python`:

    from uuid import uuid4
    from {package}._gen.order.client import OrderClient
    from {package}._gen.order.domain import PayOrder, PlaceOrder

    orders = OrderClient.connect("127.0.0.1:1310")
    order = uuid4()
    orders.place_order(order, PlaceOrder(item="tea", quantity=2), command_id=uuid4())
    orders.pay_order(order, PayOrder(), command_id=uuid4())

The order is in the list, the table `orders` of `orders.db`, and its receipt in
`receipts.txt`, both in this folder.
