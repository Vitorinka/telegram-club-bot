"""Telegram-native formatting for administrative broadcasts."""

from aiogram.types import MessageEntity
from aiogram.utils import formatting as fmt


class UnsupportedFormat(ValueError):
    pass


def _inline(node):
    if isinstance(node, str):
        return node
    if isinstance(node, list):
        return fmt.Text(*map(_inline, node))
    if node.type == "custom_emoji":
        return fmt.CustomEmoji(node.alternative_text, custom_emoji_id=node.custom_emoji_id)
    if node.type == "url":
        return fmt.TextLink(_inline(node.text), url=node.url)
    if node.type == "text_mention":
        return fmt.TextMention(_inline(node.text), user=node.user)
    styles = {
        "bold": fmt.Bold, "italic": fmt.Italic, "underline": fmt.Underline,
        "strikethrough": fmt.Strikethrough, "spoiler": fmt.Spoiler, "code": fmt.Code,
    }
    if node.type in styles:
        return styles[node.type](_inline(node.text))
    if isinstance(getattr(node, "text", None), str):
        return node.text
    raise UnsupportedFormat


def _block(block):
    if block.type == "paragraph":
        return _inline(block.text)
    if block.type == "heading":
        return fmt.Bold(_inline(block.text))
    if block.type in ("blockquote", "pullquote"):
        body = _blocks(block.blocks) if block.type == "blockquote" else _inline(block.text)
        if block.credit:
            body = fmt.Text(body, "\n", _inline(block.credit))
        return fmt.BlockQuote(body)
    if block.type == "list":
        # Captions have no list entity. Preserve Telegram's visible numbering.
        return fmt.as_list(*(fmt.Text(item.label, " ", _blocks(item.blocks)) for item in block.items))
    if block.type == "divider":
        return "───"
    if block.type == "pre":
        return fmt.Pre(_inline(block.text), language=block.language)
    raise UnsupportedFormat


def _blocks(blocks):
    return fmt.as_list(*map(_block, blocks))


def caption_content(message):
    if message.text:
        return message.text, message.entities or []
    if message.rich_message:
        return _blocks(message.rich_message.blocks).render()
    raise UnsupportedFormat


def command_content(message):
    """Strip only the leading command and shift Telegram's UTF-16 offsets."""
    parts = message.text.split(maxsplit=1)
    if len(parts) != 2:
        return "", []
    text = parts[1]
    start = len(message.text[:-len(text)].encode("utf-16-le")) // 2
    entities = []
    for entity in message.entities or []:
        end = entity.offset + entity.length
        if end > start:
            offset = max(entity.offset, start)
            entities.append(entity.model_copy(update={"offset": offset - start, "length": end - offset}))
    return text, entities


def serialize_entities(entities):
    return [e.model_dump(mode="json", exclude_none=True) for e in entities]


def restore_entities(payload):
    return [MessageEntity.model_validate(e) for e in payload.get("entities", [])]
