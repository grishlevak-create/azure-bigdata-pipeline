import logging


def any_message_exists(message):
    if message is None or message.error():
        return False

    logging.info(
        f"[Triggerer] Получено сообщение: "
        f"topic={message.topic()}, partition={message.partition()}, offset={message.offset()}"
    )
    return True


def ignore_message(message):
    pass
