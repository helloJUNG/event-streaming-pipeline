
def create_order(cursor, payload):
    cursor.execute(
        """
        INSERT INTO orders (
            order_id,
            user_id,
            amount,
            status
        )
        VALUES (%s, %s, %s, 'CREATED')
        """,
        (
            payload["orderId"],
            payload["userId"],
            payload["amount"]
        )
    )


def update_order(cursor, payload):
    cursor.execute(
        """
        UPDATE orders
           SET amount = %s,
               status = 'UPDATED',
               updated_at = NOW()
         WHERE order_id = %s
           AND status != 'CANCELLED'
        """,
        (
            payload["amount"],
            payload["orderId"]
        )
    )

    if cursor.rowcount == 0:
        raise ValueError("Order not found or already cancelled")


def cancel_order(cursor, payload):
    cursor.execute(
        """
        UPDATE orders
           SET status = 'CANCELLED',
               updated_at = NOW()
         WHERE order_id = %s
           AND status != 'CANCELLED'
        """,
        (payload["orderId"],)
    )

    if cursor.rowcount == 0:
        raise ValueError("Order not found or already cancelled")
