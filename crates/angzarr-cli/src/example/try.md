
Then, in a second terminal, in this folder, `uv run python`:

    from uuid import uuid4
    from {package}._gen.order.client import OrderClient
    from {package}._gen.order.domain import PayOrder, PlaceOrder
    from {package}.order import DefaultOrder

    orders = OrderClient.connect("127.0.0.1:1310")
    order = uuid4()
    placed = orders.place_order(order, PlaceOrder(item="tea", quantity=2), command_id=uuid4())
    print(placed.events)
    print(orders.pay_order(order, PayOrder(), command_id=uuid4()).events)
    print(orders.pay_order(order, PayOrder(), command_id=uuid4()))

    print(DefaultOrder().fold(orders.read_stream(order)))

The third is refused, as it was paid: a refusal is answered in place of the events. The last
is what the order is now, made of its events.

The order is in the list, the table `orders` of `orders.db`, and its receipt in
`receipts.txt`, both in this folder.
