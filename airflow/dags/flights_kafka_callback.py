import logging

def any_message_exists(message):
    if message is None or message.error():
        return False
    val = message.value()
    if val:
        logging.info(
            f"[Triggerer] Обнаружено сообщение! "
            f"Topic={message.topic()}, Partition={message.partition()}, Offset={message.offset()}"
        )
        return True
    return False

def ignore_message(message):
    pass