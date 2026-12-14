
import json
import pika

# Conecta ao RabbitMQ local
connection = pika.BlockingConnection(
    pika.ConnectionParameters(host="localhost")
)

channel = connection.channel()

# Declara a Exchange
channel.exchange_declare(
    exchange="orders_exchange",
    exchange_type="direct",
    durable=True
)

# Declara a fila
channel.queue_declare(
    queue="orders",
    durable=True
)

# Associa a fila à Exchange
channel.queue_bind(
    exchange="orders_exchange",
    queue="orders",
    routing_key="order.created"
)

# Cria um pedido fictício
order = {
    "order_id": 1001,
    "customer_id": 501,
    "product": "Notebook",
    "quantity": 1,
    "status": "created"
}

# Converte o pedido em JSON
message = json.dumps(order)

# Publica a mensagem
channel.basic_publish(
    exchange="orders_exchange",
    routing_key="order.created",
    body=message
)

print(f"Pedido enviado: {message}")

connection.close()
