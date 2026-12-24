from vennacor_metrics import Metrics

orders = Metrics("shop").counter("orders_total", "Orders placed")
orders.incc()
